package worker

import (
	"bytes"
	"encoding/json"
	"log"
	"time"

	"rainstorm-g33/rainstorm/cmd/client"
	"rainstorm-g33/rainstorm/core"
)

// TaskExactlyOnceState holds per-task state for exactly-once semantics.
type TaskExactlyOnceState struct {
	// Tuples we have fully processed as a consumer – used for dedupe.
	Seen map[core.TupleID]struct{} // We don't store key value here, just the IDs

	// Tuples we have sent downstream but not yet ACKed.
	Pending map[core.TupleID]core.TupleData // We store the processed key value data to resend if needed

	// HyDFS file where this task’s log lives.
	HyDFSLogFileName string

	// Job ID whose records we care about (log may contain multiple jobs).
	JobID string

	LastSeqNoProduced uint64 // highest Seq we’ve seen for THIS job as producer

	httpClient *client.HTTPClient

	logCh chan LogRecord
}

// LogRecord is one JSON line in the HyDFS log.
//
// The log file is JSONL (one JSON object per line). We treat it as a
// concatenation of segments:
//
//	{"jobID":"job-123","type":"META"}
//	{"type":"IN", "tuple":{...}, "ts_unix":...}
//	{"type":"OUT","tuple":{...}, "acked":false, "ts_unix":...}
//	...
//	{"jobID":"job-456","type":"META"}
//	{"type":"IN", ...}
//	...
type LogRecord struct {
	JobID     string          `json:"jobID,omitempty"` // only present on META
	Type      string          `json:"type"`            // "META", "IN", "OUT", "ACK", "OUT_IN", "OUT_EOS"
	TupleID   *core.TupleID   `json:"tupleID,omitempty"`
	TupleData *core.TupleData `json:"tuple_data,omitempty"`
	Acked     bool            `json:"acked,omitempty"`
	TS        string          `json:"ts,omitempty"` // seconds since epoch, for debugging
}

// NewTaskExactlyOnceState wires the HTTP client and initializes empty maps.
func NewTaskExactlyOnceState(httpClient *client.HTTPClient) *TaskExactlyOnceState {
	return &TaskExactlyOnceState{
		httpClient: httpClient,
		Seen:       make(map[core.TupleID]struct{}),
		Pending:    make(map[core.TupleID]core.TupleData),
		logCh:      make(chan LogRecord, 1048576),
	}
}

// Init loads or creates the log file for this task + jobID.
//
// The log may contain multiple jobs. We only reconstruct state from the
// *latest contiguous segment* starting at META(jobID = this.JobID) and
// ending before the next META for another job.
func (tes *TaskExactlyOnceState) Init(hyDFSLogFileName string, jobID string) {
	tes.HyDFSLogFileName = hyDFSLogFileName
	tes.JobID = jobID
	tes.Seen = make(map[core.TupleID]struct{})
	tes.Pending = make(map[core.TupleID]core.TupleData)
	if tes.logCh == nil {
		tes.logCh = make(chan LogRecord, 1048576)
	}
	tes.startLogger()

	content, err := tes.httpClient.GetHyDFSFileContent(hyDFSLogFileName)
	if err != nil || len(content) == 0 {
		// No file or empty file: create and write META for this job.
		log.Printf("[EO] log %s missing/empty; creating with META(jobID=%s)\n",
			hyDFSLogFileName, jobID)

		meta := struct {
			JobID string `json:"jobID"`
			Type  string `json:"type"`
			TS    string `json:"ts,omitempty"`
		}{
			JobID: jobID,
			Type:  "META",
			TS:    time.Now().Format(time.RFC3339),
		}

		b, err2 := json.Marshal(meta)
		if err2 != nil {
			log.Fatalf("[EO] cannot marshal META header: %v", err2)
		}
		b = append(b, '\n')

		if err := tes.httpClient.CreateHyDFSFileWithContent(hyDFSLogFileName, b); err != nil {
			log.Fatalf("[EO] cannot create HyDFS log %s: %v", hyDFSLogFileName, err)
		}

		tes.LastSeqNoProduced = 0 // since no prior records start from 0
		return
	}

	lines := bytes.Split(content, []byte("\n"))
	if len(lines) == 0 {
		return
	}

	inCurrentJobBlock := false
	sawCurrentJobMeta := false

	for _, raw := range lines {
		line := bytes.TrimSpace(raw)
		if len(line) == 0 {
			continue
		}

		// First, try to parse as META.
		var meta struct {
			JobID string `json:"jobID,omitempty"`
			Type  string `json:"type"`
		}
		if err := json.Unmarshal(line, &meta); err == nil && meta.Type == "META" {
			if meta.JobID == jobID {
				// Start (or restart) our segment for this jobID.
				inCurrentJobBlock = true
				sawCurrentJobMeta = true
				tes.Seen = make(map[core.TupleID]struct{})
				tes.Pending = make(map[core.TupleID]core.TupleData)
				tes.LastSeqNoProduced = 0
				continue
			}

			// META for some other job.
			if inCurrentJobBlock {
				// We've reached another job's META after ours: stop.
				break
			}
			// META for earlier job, before our block: skip and continue scanning.
			continue
		}

		// Non-META; only care if we're in our current job's block.
		if !inCurrentJobBlock {
			continue
		}

		var rec LogRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			log.Printf("[EO] ignoring malformed JSON line in %s: %s",
				hyDFSLogFileName, string(line))
			continue
		}

		// Convenience handle for seq tracking
		updateSeq := func(id *core.TupleID) {
			if id == nil {
				return
			}
			if id.Seq > tes.LastSeqNoProduced {
				tes.LastSeqNoProduced = id.Seq
			}
		}

		switch rec.Type {
		case "IN":
			if rec.TupleID != nil {
				tes.Seen[*rec.TupleID] = struct{}{}
			}
		case "OUT":
			if rec.TupleID != nil && !rec.Acked {
				tes.Pending[*rec.TupleID] = *rec.TupleData
			}
			updateSeq(rec.TupleID)
		case "ACK":
			// Check if we have this tupleID pending; if so, remove from Pending
			if rec.TupleID != nil {
				delete(tes.Pending, *rec.TupleID) // TODO: If there isn't an OUT against this ACK, then this delete could fail
			}
		case "META":
			// already handled above
		default:
			// unknown type – ignore
		}
	}

	if !sawCurrentJobMeta {
		// File existed, but no META for this jobID yet (meaning that there were previous jobs that had run on this task).
		// append one so that subsequent IN/OUT records are properly grouped for this job.
		log.Printf("[EO] log %s has no META for jobID=%s; appending new META\n",
			hyDFSLogFileName, jobID)

		meta := struct {
			JobID string `json:"jobID"`
			Type  string `json:"type"`
			TS    string `json:"ts,omitempty"`
		}{
			JobID: jobID,
			Type:  "META",
			TS:    time.Now().Format(time.RFC3339),
		}

		b, err2 := json.Marshal(meta)
		if err2 != nil {
			log.Fatalf("[EO] cannot marshal META header: %v", err2)
		}
		b = append(b, '\n')

		if err := tes.httpClient.AppendHyDFSFileContent(hyDFSLogFileName, b); err != nil {
			log.Fatalf("[EO] cannot append META to HyDFS log %s: %v", hyDFSLogFileName, err)
		}
	}

	log.Printf("[EO] loaded %s for job=%s: seen=%d pending=%d",
		hyDFSLogFileName, jobID, len(tes.Seen), len(tes.Pending))
}

// NextSeq returns the next sequence number for an outbound tuple for this task.
func (tes *TaskExactlyOnceState) NextSeq() uint64 {
	tes.LastSeqNoProduced++
	return tes.LastSeqNoProduced
}

// CheckDuplicateTuple returns true if this tupleID has already been seen
// (i.e., fully processed as a consumer), and records it if it’s new.
func (tes *TaskExactlyOnceState) CheckDuplicateTuple(tupleID core.TupleID) bool {
	if _, exists := tes.Seen[tupleID]; exists {
		return true
	}
	tes.Seen[tupleID] = struct{}{}
	return false
}

// MarkTuplePending records that we have emitted this tuple downstream and
// are waiting for an ACK.
func (tes *TaskExactlyOnceState) MarkTuplePending(tupleID core.TupleID, tupleData core.TupleData) {
	tes.Pending[tupleID] = tupleData
}

// MarkTupleAcked removes the tuple from Pending. You should also call
// CheckDuplicateTuple / Seen to mark it as durably done if appropriate.
func (tes *TaskExactlyOnceState) MarkTupleAcked(tupleID core.TupleID) {
	delete(tes.Pending, tupleID)
}

// AppendINLog appends an "IN" record to the HyDFS log for a tuple we have
// just accepted for processing at this task.
func (tes *TaskExactlyOnceState) AppendINLog(tupleID core.TupleID) {
	rec := LogRecord{
		Type:    "IN",
		TupleID: &tupleID,
		TS:      time.Now().Format(time.RFC3339),
	}
	tes.appendRecord(rec)
}

// AppendOUTLog appends an "OUT" record to the HyDFS log for a tuple we are
// emitting downstream (before actually sending it).
func (tes *TaskExactlyOnceState) AppendOUTLog(tupleID core.TupleID, tupleData core.TupleData, acked bool) {
	rec := LogRecord{
		Type:      "OUT",
		TupleID:   &tupleID,
		TupleData: &tupleData,
		Acked:     acked,
		TS:        time.Now().Format(time.RFC3339),
	}
	tes.appendRecord(rec)
}

// AppendACKLog (optional) appends an explicit "ACK" record when we mark
// a downstream emission as acknowledged. You can use this or rely solely
// on OUT{acked:true} if you prefer.
func (tes *TaskExactlyOnceState) AppendACKLog(tupleID core.TupleID) {
	rec := LogRecord{
		Type:    "ACK",
		TupleID: &tupleID,
		TS:      time.Now().Format(time.RFC3339),
	}
	tes.appendRecord(rec)
}

func (tes *TaskExactlyOnceState) AppendINEOSLog() {
	rec := LogRecord{
		Type: "IN_EOS",
		TS:   time.Now().Format(time.RFC3339),
	}
	tes.appendRecord(rec)
}

// AppendEOSLog appends an "EOS" record to the HyDFS log to mark that
// this task has emitted EOS downstream.
func (tes *TaskExactlyOnceState) AppendOUTEOSLog() {
	rec := LogRecord{
		Type: "OUT_EOS",
		TS:   time.Now().Format(time.RFC3339),
	}
	tes.appendRecord(rec)
}

// ---------------------- Logging in main thread ----------------------
// appendRecord marshals a LogRecord and appends it as a single JSON line
// to the HyDFS log file.
// func (tes *TaskExactlyOnceState) appendRecord(rec LogRecord) {
// 	if tes.httpClient == nil {
// 		log.Printf("[EO] appendRecord: httpClient is nil; cannot append to %s", tes.HyDFSLogFileName)
// 		return
// 	}

// 	b, err := json.Marshal(rec)
// 	if err != nil {
// 		log.Printf("[EO] failed to marshal LogRecord for %v: %v", rec.Type, err)
// 		return
// 	}
// 	b = append(b, '\n')

// 	if err := tes.httpClient.AppendHyDFSFileContent(tes.HyDFSLogFileName, b); err != nil {
// 		log.Printf("[EO] failed to append to HyDFS log %s: %v", tes.HyDFSLogFileName, err)
// 	}
// }

// ---------------------- Logging in separate goroutine for every op ----------------------
// appendRecord marshals a LogRecord and appends it as a single JSON line
// to the HyDFS log file.
// func (tes *TaskExactlyOnceState) appendRecord(rec LogRecord) {
// 	go func() {
// 		if tes.httpClient == nil {
// 			log.Printf("[EO] appendRecord: httpClient is nil; cannot append to %s", tes.HyDFSLogFileName)
// 			return
// 		}

// 		b, err := json.Marshal(rec)
// 		if err != nil {
// 			log.Printf("[EO] failed to marshal LogRecord for %v: %v", rec.Type, err)
// 			return
// 		}
// 		b = append(b, '\n')

// 		if err := tes.httpClient.AppendHyDFSFileContent(tes.HyDFSLogFileName, b); err != nil {
// 			log.Printf("[EO] failed to append to HyDFS log %s: %v", tes.HyDFSLogFileName, err)
// 		}
// 	}()
// }

// ---------------------- Logging with batching in a dedicated goroutine ----------------------
func (tes *TaskExactlyOnceState) appendRecord(rec LogRecord) {
	// Non-blocking or bounded channel as needed
	tes.logCh <- rec // blocks when buffer is full
}

// func (tes *TaskExactlyOnceState) startLogger() {
// 	go func() {
// 		for rec := range tes.logCh {
// 			if tes.httpClient == nil {
// 				log.Printf("[EO] appendRecord: httpClient is nil; cannot append to %s", tes.HyDFSLogFileName)
// 				continue
// 			}
// 			b, err := json.Marshal(rec)
// 			if err != nil {
// 				log.Printf("[EO] failed to marshal LogRecord for %v: %v", rec.Type, err)
// 				continue
// 			}
// 			b = append(b, '\n')
// 			if err := tes.httpClient.AppendHyDFSFileContent(tes.HyDFSLogFileName, b); err != nil {
// 				log.Printf("[EO] failed to append to HyDFS log %s: %v", tes.HyDFSLogFileName, err)
// 			}
// 		}
// 	}()
// }

func (tes *TaskExactlyOnceState) startLogger() {
	go func() {
		const maxBatch = 100
		const maxWait = 1000 * time.Millisecond

		buf := &bytes.Buffer{}
		ticker := time.NewTicker(maxWait)
		defer ticker.Stop()

		flush := func() {
			if buf.Len() == 0 {
				return
			}
			if tes.httpClient == nil {
				log.Printf("[EO] appendRecord: httpClient is nil; cannot append to %s", tes.HyDFSLogFileName)
				buf.Reset()
				return
			}
			if err := tes.httpClient.AppendHyDFSFileContent(tes.HyDFSLogFileName, buf.Bytes()); err != nil {
				log.Printf("[EO] failed to append to HyDFS log %s: %v", tes.HyDFSLogFileName, err)
			}
			buf.Reset()
		}

		for {
			select {
			case rec, ok := <-tes.logCh:
				if !ok {
					flush()
					return
				}

				// always write at least one
				b, err := json.Marshal(rec)
				if err != nil {
					log.Printf("[EO] failed to marshal LogRecord for %v: %v", rec.Type, err)
					continue
				}
				buf.Write(b)
				buf.WriteByte('\n')

				// try to greedily drain more from the channel up to maxBatch
				for i := 1; i < maxBatch; i++ {
					select {
					case rec2 := <-tes.logCh:
						b2, err := json.Marshal(rec2)
						if err != nil {
							log.Printf("[EO] failed to marshal LogRecord for %v: %v", rec2.Type, err)
							continue
						}
						buf.Write(b2)
						buf.WriteByte('\n')
					default:
						// channel empty for now
						break
					}
				}

				flush()

			case <-ticker.C:
				// periodic flush in case of low traffic
				flush()
			}
		}
	}()
}
