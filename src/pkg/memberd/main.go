package main

import (
	"dgm-g33/pkg/config"
	"dgm-g33/pkg/daemon"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	log.SetFlags(log.Lshortfile | log.Ltime)

	cfg, err := config.LoadFromFlags()
	if err != nil {
		log.Fatal(err)
	}

	d, err := daemon.Run(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer d.Close()

	// Graceful shutdown on SIGINT/SIGTERM
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
}
