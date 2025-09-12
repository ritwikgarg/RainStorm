# ---------------------------
# 1. Setup SSH key
# ---------------------------
SSH_KEY="$HOME/key.txt"

# Create an empty key file if it doesn't exist
if [ ! -f "$SSH_KEY" ]; then
    echo "-----BEGIN OPENSSH PRIVATE KEY-----
b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW
QyNTUxOQAAACCNuUMLHiafZ5Y7ou9KgSAQ0GoHbxtAGX7x/C+yc/t14AAAAJh+mdLtfpnS
7QAAAAtzc2gtZWQyNTUxOQAAACCNuUMLHiafZ5Y7ou9KgSAQ0GoHbxtAGX7x/C+yc/t14A
AAAEB0EgKQxt1t4eHx14TACuw3wxq1BygmE+jn/Gf2nfR3XY25QwseJp9nljui70qBIBDQ
agdvG0AZfvH8L7Jz+3XgAAAAFXJpdHdpa2czQGlsbGlub2lzLmVkdQ==
-----END OPENSSH PRIVATE KEY-----" > "$SSH_KEY"
    chmod 600 "$SSH_KEY"
    echo "Created empty key file at $SSH_KEY"
fi

# Start SSH agent and add key
eval "$(ssh-agent -s)"
ssh-add $SSH_KEY

echo "SSH key added: $SSH_KEY"

# ---------------------------
# 2. Clone or update GitLab repo inside ~/mp1
# ---------------------------
TARGET_DIR="/home/mp1"
REPO_DIR="dlq-g33"
REPO_URL="git@gitlab.engr.illinois.edu:distributed-systems/dlq-g33.git"

# Create mp1 folder if it doesn't exist
if [ ! -d "$TARGET_DIR" ]; then
    echo "Directory $TARGET_DIR does not exist, creating it..."
    sudo mkdir -p "$TARGET_DIR"
fi

sudo chmod 777 "$TARGET_DIR"
cd "$TARGET_DIR"
echo "Current directory: $(pwd)"

# sudo rm -rf "$REPO_DIR"  # Force remove existing repo to ensure a fresh start

# Clone or pull latest changes
if [ -d "$REPO_DIR" ]; then
    echo "Directory $REPO_DIR exists, pulling latest changes from main..."
    cd "$REPO_DIR"
    git checkout main
    git pull origin main
else
    echo "Cloning GitLab repo..."
    git clone "$REPO_URL"
    cd "$REPO_DIR"
    git checkout main
fi

# ---------------------------
# 2.5. Clean up logs for current VM
# ---------------------------
# LOGS_DIR="$TARGET_DIR/$REPO_DIR/src/logs"

# if [ -d "$LOGS_DIR" ]; then
#     echo "Cleaning up logs in $LOGS_DIR..."

#     # Extract VM number from hostname (last digit in ...-330X)
#     HOSTNAME=$(hostname)
#     VM_NUM=$(echo "$HOSTNAME" | grep -oP '330\K[0-9]')

#     echo "Current VM number: $VM_NUM"

#     cd "$LOGS_DIR"

#     # Create an array of all VM log files
#     VM_FILES=()
#     for i in {1..10}; do
#         VM_FILES+=("vm${i}.log")
#     done

#     # Iterate through the array and delete files not matching current VM
#     for f in "${VM_FILES[@]}"; do
#         if [ -f "$f" ]; then
#             if [[ "$f" != "vm${VM_NUM}.log" ]]; then
#                 echo "Deleting $f..."
#                 rm -f -- "$f"
#             else
#                 echo "Keeping $f"
#             fi
#         fi
#     done

#     echo "Logs cleaned. Only vm${VM_NUM}.log should remain."
# else
#     echo "Logs directory not found at $LOGS_DIR. Skipping cleanup."
# fi

# ---------------------------
# 3. Start fresh tmux session and run Go program (shared for all users)
# ---------------------------
TMUX_SESSION="cs-425-shared"
TMUX_SOCKET="/tmp/tmux-cs-425.sock"
SRC_DIR="$TARGET_DIR/$REPO_DIR/src/main"

echo "Cleaning up any old tmux server..."
sudo tmux -S $TMUX_SOCKET kill-server 2>/dev/null || echo "No tmux server running."

echo "Creating new tmux session: $TMUX_SESSION"
sudo tmux -S $TMUX_SOCKET new-session -d -s $TMUX_SESSION "cd $SRC_DIR && go run main.go >> ./go.out.txt 2>&1"

echo "Tmux session '$TMUX_SESSION' created fresh."
echo "Attach using: tmux -S $TMUX_SOCKET attach -t $TMUX_SESSION"
