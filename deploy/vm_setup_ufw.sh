sudo ufw --force reset
sudo ufw default deny incoming
sudo ufw default allow outgoing

# Local switch subnet (et1 interface)
sudo ufw allow in on et1 from 10.0.10.0/24
sudo ufw allow out on et1 to 10.0.10.0/24

# Internet access (enp1s0 interface)
sudo ufw allow out on enp1s0

sudo ufw enable
sudo ufw status verbose
