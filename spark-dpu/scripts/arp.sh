#!/bin/bash

# Define the topology and network information
declare -A NODES
NODES["CPU1"]="192.168.200.1 b8:ce:f6:cf:9b:40 enp1s0f0np0"
NODES["CPU2"]="192.168.200.2 b8:ce:f6:cf:9b:58 enp1s0f0np0"
NODES["CPU3"]="192.168.200.3 24:8a:07:a2:ee:98 enp24s0np0"
NODES["DPU1"]="192.168.200.5 02:80:af:35:33:77 enp3s0f0s0"
NODES["DPU2"]="192.168.200.6 02:d9:0b:f9:22:03 enp3s0f0s0"

# Function to add ARP entries on a single node
add_arp_entries() {
    local NODE_NAME=$1
    local NODE_IP=$2
    local NODE_INTERFACE=$3
    echo "Adding ARP entries for $NODE_NAME ($NODE_IP) on interface $NODE_INTERFACE..."
    # Loop through all nodes to add their ARP entries, except the current node
    for OTHER_NODE in "${!NODES[@]}"; do
        if [[ "$OTHER_NODE" != "$NODE_NAME" ]]; then
            # Extract IP and MAC address of the other node
            OTHER_IP=$(echo "${NODES[$OTHER_NODE]}" | awk '{print $1}')
            OTHER_MAC=$(echo "${NODES[$OTHER_NODE]}" | awk '{print $2}')
            # Add the ARP entry
            echo "Adding ARP entry: $OTHER_IP -> $OTHER_MAC on $NODE_NAME"
            sudo ip neigh add $OTHER_IP lladdr $OTHER_MAC dev $NODE_INTERFACE nud permanent 2>/dev/null || \
            echo "Failed to add ARP entry for $OTHER_IP on $NODE_NAME (might already exist)"
        fi
    done
    echo "Finished adding ARP entries for $NODE_NAME."
}

# Main script logic
for NODE in "${!NODES[@]}"; do
    # Extract IP, MAC, and interface for the current node
    NODE_INFO=${NODES[$NODE]}
    NODE_IP=$(echo "$NODE_INFO" | awk '{print $1}')
    NODE_INTERFACE=$(echo "$NODE_INFO" | awk '{print $3}')
    # Check if we are running the script on the current node
    # CURRENT_IP=$(hostname -I | awk '{print $1}')
    CURRENT_IP=$1
    if [[ "$NODE_IP" == "$CURRENT_IP" ]]; then
        echo "Running on $NODE ($NODE_IP). Adding ARP entries locally..."
        add_arp_entries "$NODE" "$NODE_IP" "$NODE_INTERFACE"
    # else
    #     echo "Connecting to $NODE ($NODE_IP) via SSH to add ARP entries..."
    #     ssh $NODE_IP "$(typeset -f add_arp_entries); add_arp_entries \"$NODE\" \"$NODE_IP\" \"$NODE_INTERFACE\""
    fi
done
echo "All ARP entries have been added successfully."
