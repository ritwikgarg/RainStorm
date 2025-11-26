package leader

import (
	"bufio"
	"log"
	"os"
	"path/filepath"
	"rainstorm-g33/rainstorm/core"
	"strconv"
	"sync/atomic"
	"time"
)

type Source struct {
	leader                 *Leader // reference to leader for routing + logging
	SourceFileDir          string
	SourceFileName         string
	SourceExactlyOnceState *SourceExactlyOnceState
	InputRate              int           // tuples per second
	stopCh                 chan struct{} // for controlled shutdown
}

func NewSource(l *Leader, dir, file string, rate int) *Source {
	return &Source{
		leader:                 l,
		SourceExactlyOnceState: l.SourceExactlyOnceState,
		SourceFileDir:          dir,
		SourceFileName:         file,
		InputRate:              rate,
		stopCh:                 make(chan struct{}),
	}
}

func (s *Source) Start() {
	go s.run()
}

// Optional: allow a clean stop later if you want
func (s *Source) Stop() {
	close(s.stopCh)
}

func (s *Source) run() {
	filePath := filepath.Join(s.SourceFileDir, s.SourceFileName)

	f, err := os.Open(filePath)
	if err != nil {
		log.Printf("[source] failed to open %s: %v", filePath, err)
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)

	if s.InputRate <= 0 {
		s.InputRate = 1
	}
	delay := time.Second / time.Duration(s.InputRate)

	var seq uint64

	log.Printf("[source] starting stream from %s at %d tps\n", filePath, s.InputRate)

	for scanner.Scan() {
		select {
		case <-s.stopCh:
			log.Printf("[source] stopping")
			return
		default:
		}

		line := scanner.Text()

		// Monotonic sequence for TupleID
		curSeq := atomic.AddUint64(&seq, 1)

		// Stage -1, Task 0: source is a special "logical" task on leader
		tupleID := core.TupleID{
			Stage:     -1,
			TaskIndex: 0,
			Seq:       curSeq,
		}

		// For our apps, source just needs a balanced key for Stage 1 (filter),
		// which is stateless. We don't care about semantic grouping at source,
		// only that load is spread reasonably. Using the line number as key
		// gives stable routing per distinct line.
		value := extractKeyFromCSV(line)

		tuple := core.Tuple{
			ID:    tupleID,
			Key:   strconv.Itoa(int(curSeq)),
			Value: value,
			Type:  core.Data,
		}

		tupleData := core.TupleData{
			Key:   tuple.Key,
			Value: tuple.Value,
		}

		s.SourceExactlyOnceState.LogOUTAndMarkPending(tupleID, tupleData)

		// Route using the leader (to Stage 0 operator tasks, i.e., first stage)
		s.leader.RouteSourceTuple(tuple)

		time.Sleep(delay)
	}

	tupledID := core.TupleID{
		Stage:     -1,
		TaskIndex: 0,
		Seq:       atomic.AddUint64(&seq, 1),
	}

	log.Printf("[source] reached end of source file %s, sending EOS to next stage with tuple ID: %+v\n", filePath, tupledID)

	s.leader.BroadcastEOSToNextStage(tupledID)

	if err := scanner.Err(); err != nil {
		log.Printf("[source] read error: %v", err)
	}
}

// extractKeyFromCSV chooses a source-stage key for routing to Stage 1.
//
// For both Application 1 and 2, Stage 1 is stateless (Filter), and the
// "real" grouping key (Nth column) is introduced later (before aggregation).
// At the source, we just need a reasonably balanced and stable key.
//
// Here we simply use the entire line as the key. This means:
//   - Equal lines always route to the same filter task.
//   - Distinct lines are spread based on hash(line).
//
// This is good enough for load balancing and does not affect correctness.
func extractKeyFromCSV(line string) string {
	return line
}
