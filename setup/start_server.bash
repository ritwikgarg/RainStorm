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
# 3. Start tmux session and run Go program
# ---------------------------
TMUX_SESSION="cs-425"
SRC_DIR="$TARGET_DIR/$REPO_DIR/src/main"

# Start a new tmux session or attach if it exists
tmux has-session -t $TMUX_SESSION 2>/dev/null

if [ $? != 0 ]; then
    echo "Creating new tmux session: $TMUX_SESSION"
    tmux new-session -d -s $TMUX_SESSION
else
    echo "Attaching to existing tmux session: $TMUX_SESSION"
fi

# Send commands to tmux session
tmux send-keys -t $TMUX_SESSION "cd $SRC_DIR" C-m
tmux send-keys -t $TMUX_SESSION "go run main.go" C-m

echo "Tmux session '$TMUX_SESSION' is running 'go run main.go' in $SRC_DIR"
echo "You can attach to it using: tmux attach-session -t $TMUX_SESSION"
