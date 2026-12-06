# Kernel setting for Cassandra (it memory-maps many files). Once per VM, as a user with sudo.
# Kept as a script so that there is a record of the change; verify with: sysctl vm.max_map_count

echo 'vm.max_map_count=1048575' | sudo tee /etc/sysctl.d/99-cassandra.conf && sudo sysctl --system
