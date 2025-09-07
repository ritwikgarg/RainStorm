#!/bin/bash

# Check for argument
if [ $# -lt 1 ]; then
    echo "Usage: $0 <setup|start>"
    exit 1
fi

ACTION=$1  # "setup" or "start"

# List of servers
servers=(
"ritwikg3@fa25-cs425-3301.cs.illinois.edu"
# "ritwikg3@fa25-cs425-3302.cs.illinois.edu"
# "ritwikg3@fa25-cs425-3303.cs.illinois.edu"
# "ritwikg3@fa25-cs425-3304.cs.illinois.edu"
# "ritwikg3@fa25-cs425-3305.cs.illinois.edu"
# "ritwikg3@fa25-cs425-3306.cs.illinois.edu"
# "ritwikg3@fa25-cs425-3307.cs.illinois.edu"
# "ritwikg3@fa25-cs425-3308.cs.illinois.edu"
# "ritwikg3@fa25-cs425-3309.cs.illinois.edu"
# "ritwikg3@fa25-cs425-3310.cs.illinois.edu"
)

# Determine which script to run
if [ "$ACTION" == "setup" ]; then
    LOCAL_SCRIPT="./setup.bash"
elif [ "$ACTION" == "start" ]; then
    LOCAL_SCRIPT="./start_server.bash"
else
    echo "Invalid action: $ACTION"
    echo "Usage: $0 <setup|start>"
    exit 1
fi

REMOTE_SCRIPT="~/$(basename $LOCAL_SCRIPT)"

for server in "${servers[@]}"; do
    echo "Copying $LOCAL_SCRIPT to $server..."
    scp "$LOCAL_SCRIPT" "$server:$REMOTE_SCRIPT"

    echo "Running $REMOTE_SCRIPT on $server..."
    ssh -t "$server" "bash $REMOTE_SCRIPT"
done
