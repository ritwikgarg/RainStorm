#!/bin/bash

# Exit immediately if a command fails
set -e

echo "=== Starting VM setup ==="

# ---------------------------
# 1. Install dependencies
# ---------------------------
echo "Installing required packages..."
sudo dnf install -y wget vim tmux openssh-clients

# ---------------------------
# 2. Upgrade Go
# ---------------------------
GO_VERSION="1.25.0"
GO_TAR="go${GO_VERSION}.linux-amd64.tar.gz"
GO_URL="https://go.dev/dl/${GO_TAR}"

echo "Removing old Go (if any)..."
sudo rm -rf /usr/local/go

echo "Downloading Go ${GO_VERSION}..."
wget -q $GO_URL

echo "Extracting Go..."
sudo tar -C /usr/local -xzf $GO_TAR
rm $GO_TAR

# Update PATH permanently
echo "Setting Go paths..."
if ! grep -q "/usr/local/go/bin" ~/.bashrc; then
    echo 'export PATH=/usr/local/go/bin:$PATH' >> ~/.bashrc
fi
export PATH=/usr/local/go/bin:$PATH

echo "Go version: $(go version)"

# ---------------------------
# 3. Setup SSH key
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
# 4. Clone or update GitLab repo inside ~/mp1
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
# 5. Verify tmux and Go
# ---------------------------
echo "Tmux version: $(tmux -V)"
echo "Go version after setup: $(go version)"

echo "=== VM setup completed! ==="
echo "Restart your shell or run 'source ~/.bashrc' to apply PATH changes."