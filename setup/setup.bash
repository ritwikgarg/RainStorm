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
# 2. Upgrade Go (for ALL users, including root)
# ---------------------------
# GO_VERSION="1.25.0"
# GO_TAR="go${GO_VERSION}.linux-amd64.tar.gz"
# GO_URL="https://go.dev/dl/${GO_TAR}"

# echo "Removing old Go (if any)..."
# sudo rm -rf /usr/local/go

# echo "Downloading Go ${GO_VERSION}..."
# wget -q $GO_URL

# echo "Extracting Go..."
# sudo tar -C /usr/local -xzf $GO_TAR
# rm -f $GO_TAR

# # Ensure PATH is set permanently for current user
# if ! grep -q "/usr/local/go/bin" "$HOME/.bashrc"; then
#     echo "Adding Go to PATH in ~/.bashrc..."
#     echo 'export PATH=/usr/local/go/bin:$PATH' >> "$HOME/.bashrc"
# fi

# # Ensure PATH is set permanently for root user as well
# if ! sudo grep -q "/usr/local/go/bin" /root/.bashrc 2>/dev/null; then
#     echo "Adding Go to PATH in /root/.bashrc..."
#     sudo bash -c 'echo "export PATH=/usr/local/go/bin:\$PATH" >> /root/.bashrc'
# fi

# # Apply changes immediately for current shell
# export PATH=/usr/local/go/bin:$PATH

# # Apply changes immediately for root (so `sudo go` works right away)
# sudo env "PATH=/usr/local/go/bin:$PATH" go version || true

echo "Go version for current user: $(go version)"
echo "Go version for root (via sudo): $(sudo env "PATH=/usr/local/go/bin:$PATH" go version)"


# ---------------------------
# 3. Setup SSH key
# ---------------------------
SSH_KEY="$HOME/key.txt"

if [ ! -f "$SSH_KEY" ]; then
    echo "Creating SSH key file..."
    cat > "$SSH_KEY" << 'EOF'
-----BEGIN OPENSSH PRIVATE KEY-----
b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW
QyNTUxOQAAACCNuUMLHiafZ5Y7ou9KgSAQ0GoHbxtAGX7x/C+yc/t14AAAAJh+mdLtfpnS
7QAAAAtzc2gtZWQyNTUxOQAAACCNuUMLHiafZ5Y7ou9KgSAQ0GoHbxtAGX7x/C+yc/t14A
AAAEB0EgKQxt1t4eHx14TACuw3wxq1BygmE+jn/Gf2nfR3XY25QwseJp9nljui70qBIBDQ
agdvG0AZfvH8L7Jz+3XgAAAAFXJpdHdpa2czQGlsbGlub2lzLmVkdQ==
-----END OPENSSH PRIVATE KEY-----
EOF
    chmod 600 "$SSH_KEY"
    echo "SSH key created at $SSH_KEY"
fi

echo "Starting SSH agent..."
eval "$(ssh-agent -s)"
ssh-add "$SSH_KEY"

# ---------------------------
# 4. Clone or update GitLab repo inside ~/mp1
# ---------------------------
TARGET_DIR="/home/mp2"
REPO_DIR="dgm-g33"
REPO_URL="git@gitlab.engr.illinois.edu:distributed-systems/dgm-g33.git"

# Create mp1 folder if it doesn't exist
if [ ! -d "$TARGET_DIR" ]; then
    echo "Creating directory $TARGET_DIR..."
    sudo mkdir -p "$TARGET_DIR"
fi

sudo chmod 777 "$TARGET_DIR"

cd "$TARGET_DIR"
echo "Current directory: $(pwd)"

if [ -d "$REPO_DIR" ]; then
    echo "Directory $REPO_DIR exists, pulling latest changes from main..."
    cd "$REPO_DIR"
    git checkout main || true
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
echo "Go version final check: $(go version)"

echo "=== VM setup completed! ==="
echo "Run 'source ~/.bashrc' or restart your shell to make PATH changes permanent."
