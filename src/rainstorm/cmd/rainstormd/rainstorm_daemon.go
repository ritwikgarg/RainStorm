package rainstorm_daemon

import (
	"context"
	"log"
	"rainstorm-g33/config"
	nodeid "rainstorm-g33/membership/node"
	"rainstorm-g33/membership/store"
	"rainstorm-g33/rainstorm/cmd/client"
	"rainstorm-g33/rainstorm/cmd/server"
	"rainstorm-g33/rainstorm/core"
	"rainstorm-g33/rainstorm/leader"
	agent "rainstorm-g33/rainstorm/worker"
	"time"
)

type RainstormDaemon struct {
	cfg        config.Config
	httpClient *client.HTTPClient
	httpServer *server.HTTPServer
	cancel     context.CancelFunc
}

func Run(cfg config.Config, st *store.Store, selfNodeID nodeid.NodeID) (*RainstormDaemon, error) {

	// Context for background services (ring manager, shutdown)
	ctx, cancel := context.WithCancel(context.Background())
	httpClient := client.NewHTTPClient(cfg)

	var newleader *leader.Leader
	var newWorkerAgent *agent.Agent
	var handlers server.Handlers

	if cfg.IsIntroducer {
		log.Println("Starting leader services...")
		newleader = leader.NewLeader(ctx, st, httpClient, cfg)

		handlers = server.Handlers{
			OnTaskFailed:       newleader.HandleTaskFailed,
			OnStartRainstorm:   newleader.StartJob,
			OnKillTaskFromUser: newleader.KillTaskRequestFromUser,
			OnGetTaskMap:       newleader.GetTaskMap,
		}

	} else {
		log.Println("Starting worker services...")
		newWorkerAgent = agent.NewAgent(cfg.Introducer, core.WorkerInfo{
			NodeID: selfNodeID,
		}, httpClient, cfg)

		handlers = server.Handlers{
			OnStart:         newWorkerAgent.StartTask,
			OnStop:          newWorkerAgent.StopTask,
			OnKill:          newWorkerAgent.KillTask,
			OnTaskMapUpdate: newWorkerAgent.HandleTaskMapUpdate,
		}
	}

	httpServer := server.NewServer(cfg.RainstormHTTP, handlers)

	rainstormd := &RainstormDaemon{
		cfg:        cfg,
		httpClient: httpClient,
		httpServer: httpServer,
		cancel:     cancel,
	}

	go func() {
		if err := httpServer.Start(); err != nil {
			log.Printf("rainstorm HTTP server: %v\n", err)
		}
	}()

	return rainstormd, nil
}

// Close gracefully stops HTTP, ring manager subscription, and background context.
func (d *RainstormDaemon) Close() {
	// Stop accepting new HTTP conns and give in-flight up to 5s to finish
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if d.httpServer != nil {
		_ = d.httpServer.Shutdown(ctx)
	}

	// Cancel background context (if anything else is using it)
	if d.cancel != nil {
		d.cancel()
	}

	// Optional: flush logs, sync storage state, etc.
	log.Println("rainstorm daemon closed")
}
