# Hybrid Distributed File System (HyDFS) - Group 33

## Overview
hydfs-g33 is a distributed systems project implementing group membership, failure detection, and gossip-based communication. The system is built in Go and designed to run across multiple virtual machines (VMs). It supports dynamic membership, failure detection using ping/ack and gossip heartbeat protocols along with piggyback dissemination of membership information.
## Features
* **Group Membership:** Each VM maintains a membership list and updates it using gossip/pingack protocols.
* **Failure Detection:** Nodes periodically ping/gossip to each other and use suspicion mechanisms to detect failures.
* **Gossip/PingACK Protocol:** Membership and state changes are propagated efficiently using piggy-back communication.
* **Configurable:** System parameters are controlled via a central `config.json` file and also from command-line flags.


## Directory Structure

```
config.json            # System configuration file
README.md              # Project documentation
dataset/               # Test datasets and sample files
  business_*.txt
  text_*.txt
llm/                   # LLM notes and chat logs
  chat.txt
setup/                 # Scripts for VM setup and orchestration
  setup.bash           # Local setup script
  vm_setup.bash        # VM setup automation
  start_server.bash    # Start membership server
  kill.bash            # Kill all running processes

src/                   # Source code (Go)
  go.mod               # Go module file
  config/
    config.go
  ctl/
    hydfsctl_daemon.go
  hydfs/
    cmd/
      hydfsd/
        hydfs_daemon.go
      server/
        http_server.go
    ring/
      replica_manager.go
      ring_manager.go
      ring.go
    routing/
      router.go
    storage/
      chunk_store.go
      file_enumerator.go
      file_store.go
      fs_paths.go
      manifest.go
    utils/
      ascii_ring.go
      ids.go
    main/
      main.go
    membership/
      daemon/
        config_diff.go
        daemon.go
      node/
        nodeid.go
      protocol/
        common/
          inflight.go
          peers.go
        gossip/
          loop.go
        pingack/
          loop.go
      store/
        membership.go
        subscriber.go
      suspicion/
        manager.go
      transport/
        udp.go
      utils/
        colors.go
      wire/
        codec.go
  utils/
    utils.go
```


## Getting Started

To get started with hydfs-g33, follow these steps:

### Clone the Repository
```
git clone <your-repo-url>
cd hydfs-g33
```

### Installation & Setup

#### Prerequisites
- Go 1.18+
- Bash (for setup scripts)
- Access to multiple VMs or containers (recommended for distributed testing)

#### Install Dependencies
```
cd src
# Install Go dependencies
go mod tidy
```
## How to Run

### 1. VM Setup & Run
Use the provided scripts in the `setup/` directory to initialize and start the system:
```
# Setup VMs and environment
bash setup/vm_setup.bash
# Start the server
bash setup/start_server.bash
```

On each VM, run the setup script to install dependencies and clone the repo:

```
cd setup
bash setup.bash
```

Or, to automate setup and startup across all VMs from one machine:

```
bash vm_setup.bash setup   # Setup all VMs
bash vm_setup.bash start   # Start servers on all VMs
```

### 2. Start the HyDFS Daemon

If the automation scripts were run, the hydfs daemon will already be running on each VM. You can attach to the session (if using tmux):

```
sudo tmux -S /tmp/tmux-cs-425-mp3.sock attach-session -t cs-425-shared-mp3
```

Or run directly:

```
--> if introducer:
    sudo tmux -S /tmp/tmux-cs-425-mp3.sock new-session -d -s cs-425-shared-mp3 "cd /home/mp3/hydfs-g33/src/main && go run main.go -is-introducer"
--> else:
    sudo tmux -S /tmp/tmux-cs-425-mp3.sock new-session -d -s cs-425-shared-mp3 "cd /home/mp3/hydfs-g33/src/main && go run main.go -introducer=fa25-cs425-3301.cs.illinois.edu:6000"
```

### 3. Hydfs CTL Daemon
To interact with the hydfs daemon, you can use the hydfsctl daemon located in `src/ctl/hydfsctl_daemon.go`. This tool allows you to send commands and queries to the running hydfs daemon.

```
sudo tmux -S /tmp/tmux-cs-425-mp3-ctl.sock attach-session -t cs-425-shared-mp3-ctl
```

Or run directly:

```
sudo tmux -S /tmp/tmux-cs-425-mp3-ctl.sock new-session -d -s cs-425-shared-mp3-ctl "cd /home/mp3/hydfs-g33/src/ctl && go run hydfsctl_daemon.go -is-ctl-client"
```

### 4. Hydfs Daemon Features
The hydfs daemon provides the following features: 
 - Ring management, data storage, routing, and an HTTP server for configuration and monitoring.
 - Uses membership management, gossip/pingack protocols, and failure detection.

### 5. Monitor Membership & Failures

Membership and failure events are logged and can be monitored via the daemon output. Configuration is managed via `config.json` and command-line flags.

## Usage

- Configuration is managed via `config.json`.
- Main entry point for the hydfs daemon is in `src/hydfs/`.
- Main entry point for membership is in `src/membership/`.
- Membership, gossip, and failure detection logic are in `src/membership/protocol/`, `src/membership/store/`, and `src/membership/suspicion/`.

## Ports Information

- **5000:** Application port (UDP). Each node runs its main membership and gossip protocol on this port.
- **6000:** Introducer port (TCP). Used for new nodes joining the group; the introducer listens here for join requests.
- **8080:** HTTP server port (TCP). Used for changing configuration parameters at runtime via HTTP requests.
- **10010**: Hydfs Daemon port (TCP). Used for hydfs daemon operations.

## Hydfs Daemon Commands

The hydfs daemon supports various commands for file operations and system management. Use the hydfsctl daemon to send commands to the hydfs daemon.
## Example Commands
- **Create a file:**
  ```
  create <localfilename> <HyDFSfilename>
  ```
- **Append to a file:**
  ``` 				
  append <localfilename> <HyDFSfilename>
  ```
- **Download a file:**
  ```
  get <HyDFSfilename> <localfilename>
  ```
- **Merge file replicas:**
  ```
  merge <HyDFSfilename>
  ```
- **List file replicas:**
  ```
  ls <HyDFSfilename>
  ```
- **List all stored files:**
  ```
  liststore
  ```
- **Download from a specific replica:**
  ```
  getfromreplica <VMAddress> <HyDFSfilename> <localfilename>
  ```
- **List ring node IDs and tokens:**
  ```
  list_mem_ids
  ```
- **Multiple file operations:**
  ```
  multiappend <HyDFSfilename> <VMi> <VMj> ... <localfilei> <localfilej> ...
  ```
- **Create multiple files:**
  ```
  multicreate n <localfile> ...
  ```
- **Help command:**
  ```
  help
  ```
- **Exit the hydfsctl daemon:**
  ``` 
  exit | quit
  ```

## Membership API Endpoints

The HTTP server (port 8080) exposes several endpoints for monitoring and controlling the distributed group membership system. Example usage with `curl`:

--> Example VM address used here: `http://fa25-cs425-3301.cs.illinois.edu:8080`

- **Get current configuration:**
  ```sh
  curl http://fa25-cs425-3301.cs.illinois.edu:8080/get | python -m json.tool --sort-keys
  ```
- **Set configuration (from deployed config.json file):**
  ```sh
  curl http://fa25-cs425-3301.cs.illinois.edu:8080/set | python -m json.tool --sort-keys
  ```
- **List all members:**
  ```sh
  curl http://fa25-cs425-3301.cs.illinois.edu:8080/list_mem | python -m json.tool --sort-keys
  ```
- **List self information:**
  ```sh
  curl http://fa25-cs425-3301.cs.illinois.edu:8080/list_self | python -m json.tool --sort-keys
  ```
- **Display suspected failed nodes:**
  ```sh
  curl http://fa25-cs425-3301.cs.illinois.edu:8080/display_suspects | python -m json.tool --sort-keys
  ```
- **Display protocol information:**
  ```sh
  curl http://fa25-cs425-3301.cs.illinois.edu:8080/display_protocol | python -m json.tool --sort-keys
  ```
- **Leave the group:**
  ```sh
  curl http://fa25-cs425-3301.cs.illinois.edu:8080/leave | python -m json.tool --sort-keys
  ```
- **Switch protocol/suspicion settings:**
  **To switch to pingack protocol with suspicion disabled:**
  ```sh
  curl -s -X POST http://fa25-cs425-3301.cs.illinois.edu:8080/switch -d '{"protocol":"pingack","suspicion":"disabled"}' -H 'content-type: application/json' | python -m json.tool --sort-keys
  ```
  To switch to gossip protocol with suspicion disabled:
  ```sh
  curl -s -X POST http://fa25-cs425-3301.cs.illinois.edu:8080/switch -d '{"protocol":"gossip","suspicion":"disabled"}' -H 'content-type: application/json' | python -m json.tool --sort-keys
  ```
  To enable suspicion with a custom suspicion time (e.g., 1s) for pingack protocol:
  ```sh
  curl -s -X POST http://fa25-cs425-3301.cs.illinois.edu:8080/switch -d '{"protocol":"pingack","suspicion":"enabled","suspicion_time":"1s"}' -H 'content-type: application/json' | python -m json.tool --sort-keys
  ```
  To enable suspicion with a custom suspicion time (e.g., 1s) for gossip protocol:
  ```sh
  curl -s -X POST http://fa25-cs425-3301.cs.illinois.edu:8080/switch -d '{"protocol":"gossip","suspicion":"enabled","suspicion_time":"1s"}' -H 'content-type: application/json' | python -m json.tool --sort-keys
  ```
These endpoints allow you to query and modify the system state, view membership and suspicion lists, and control protocol settings at runtime.

## Contributing

Contributions are welcome!

## Authors & Acknowledgments
- Group 33, Distributed Systems (CS 425), Fall 2025
- Special thanks to course staff and contributors