package main

import (
	"flag"
	"log"
	"net"
	"os"
	"time"

	nodeid "dgm-g33/pkg/node"
	"dgm-g33/pkg/store"
	"dgm-g33/pkg/transport"
	"dgm-g33/pkg/wire"
)

// message types for this demo only
const (
	helloReq wire.MsgType = 100
	helloRes wire.MsgType = 101
)

func main() {

	log.SetFlags(log.Lshortfile)

	var (
		bind         = flag.String("bind", ":5000", "UDP bind address (ip:port)")
		self         = flag.String("self", "127.0.0.1:5000", "self advertised address (ip:port)")
		isIntroducer = flag.Bool("is-introducer", false, "is this node the introducer (first node in cluster)")
		introducer   = flag.String("introducer", "", "peer address to send initial hello to (ip:port, optional)")
	)
	flag.Parse()
	log.Print("Is-Introducer: ", *isIntroducer, "\n")
	if (*introducer == "" && !*isIntroducer) || (*introducer != "" && *isIntroducer) {
		log.Println("either set -introducer or -is-introducer, but not both")
		os.Exit(1)
	}

	// --- build self NodeID + store ---
	selfEP, err := nodeid.ParseStringToEndpoint(*self)
	if err != nil {
		log.Println("bad -self:", err)
		os.Exit(1)
	}
	selfID := nodeid.New(selfEP)
	st := store.New(selfID) // seeds self as Alive inc=0 (or 100 in your current code)
	st.Snapshot()           // just to log it

	// --- UDP listener ---
	udp, err := transport.Listen(*bind)
	if err != nil {
		log.Println("listen error:", err)
		os.Exit(1)
	}
	defer udp.Close()
	log.Printf("\nlistening on %s; self=%s\n", *bind, selfID.NodeIDToString())

	// --- receiver loop ---
	go func() {
		buf := make([]byte, 64<<10) // 64KB
		for {
			n, from, err := udp.Read(buf)
			if err != nil {
				log.Println("read error:", err)
				return
			}
			msg, err := wire.DecodeMessage(buf[:n])
			if err != nil {
				log.Println("decode error:", err)
				continue
			}

			switch msg.Type {
			case helloReq:
				// merge their view
				log.Print("Received helloReq list: ", msg.List, "\n")
				if len(msg.List) > 0 {
					st.MergeFullList(msg.List)
				}
				// reply with our full list
				membershipList, _ := st.Snapshot()
				log.Printf("Received inside helloReq after getting snapshot")
				reply := wire.Message{
					Type: helloRes,
					List: membershipList,
				}
				b, _ := wire.EncodeMessage(reply)
				_ = udp.WriteTo(b, from)

			case helloRes:
				// final merge
				if len(msg.List) > 0 {
					st.MergeFullList(msg.List)
				}

			default:
				// also accept normal gossip/ping payloads if they show up
				if len(msg.List) > 0 {
					st.MergeFullList(msg.List)
				}
			}

			printTable("after receive", st)
		}
	}()

	// --- optional: send initial hello to peer ---
	// TODO: Change connection to introducer to TCP instead of UDP
	if *introducer != "" {
		to, err := net.ResolveUDPAddr("udp", *introducer)
		if err != nil {
			log.Println("bad -peer:", err)
			os.Exit(1)
		}

		membershipList, _ := st.Snapshot()
		log.Print("Received inside peer after getting snapshot")
		msg := wire.Message{
			Type: helloReq,
			List: membershipList,
		}
		b, _ := wire.EncodeMessage(msg)
		if err := udp.WriteTo(b, to); err != nil {
			log.Println("send error:", err)
		} else {
			log.Printf("sent helloReq to %s\n", *introducer)
		}
	}

	// keep process alive
	select {}
}

func printTable(tag string, st *store.Store) {
	membershipList, _ := st.Snapshot()
	list := membershipList
	log.Printf("\n== %s @ %s ==\n", tag, time.Now().Format(time.RFC3339))
	for _, m := range list {
		log.Printf("  %s  inc=%d  state=%v  at=%s\n",
			m.ID.NodeIDToString(), m.Incarnation, m.State, m.LastUpdate.Format(time.Kitchen))
	}
	if len(list) == 0 {
		log.Println("  (empty)")
	}
}
