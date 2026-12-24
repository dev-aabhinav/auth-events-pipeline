# Deploying the demo to a free Oracle Cloud VM (M9)

This puts the whole stack on one always-on VM. The Grafana dashboard is
public and read-only, with no login. Everything else is reachable only
through SSH. All data is synthetic: the simulator invents every person and
IP address. Design and risks: [ADR 0029](adr/0029-public-demo-vm.md).

## What it costs
- **Nothing, within Oracle's Always Free limits.** Checked on 2026-12-24 on
  Oracle's [Always Free Resources](https://docs.oracle.com/en-us/iaas/Content/FreeTier/resourceref.htm)
  page:
  - Ampere A1 (Arm): 1,500 OCPU hours and 9,000 GB hours a month, equal to
    2 OCPUs and 12 GB of memory;
  - 200 GB of block storage, which includes the boot volume (minimum 47 GB);
  - A1 instances must be in your home region.
- **Oracle can reclaim an Always Free VM it considers idle.** Idle means
  that over 7 days the 95th-percentile CPU, the network use and (for A1)
  the memory use are all under 20%.
  - The stack used 2.8 GB of memory on the development machine, about 23%
    of 12 GB. That is measured there, not on the VM: the VM's usage is
    **not measured yet**.
- Signing up needs a card for identity checks. Stay on the free tier: an
  upgrade to Pay As You Go keeps the free resources free, but anything
  above the limits is then billed.

## What's public
| Service | Where | Who can reach it |
|---|---|---|
| Grafana | `http://<public IP>:3000` | anyone. Read-only (Viewer), no login form, no basic auth |
| Airflow | `127.0.0.1:8081` on the VM | you, through an SSH tunnel |
| Keycloak | `127.0.0.1:8080` on the VM | you, through an SSH tunnel |
| Warehouse | `127.0.0.1:5433` on the VM | you, through an SSH tunnel |

## Steps
1. **Create an Oracle Cloud account** (Free Tier) and pick a home region.
2. **Create the VM**: Compute → Instances → Create instance.
   - Image: **Canonical Ubuntu 24.04** (the aarch64 build is chosen to
     match the shape).
   - Shape: **VM.Standard.A1.Flex, 2 OCPUs, 12 GB memory**.
   - Networking: a public subnet, with "assign a public IPv4 address" on.
   - SSH keys: upload your **public** key (`~/.ssh/id_ed25519.pub`).
   - Advanced options → Management → **cloud-init script**: paste
     [`deploy/vm/cloud-init.yaml`](../deploy/vm/cloud-init.yaml).
   - If you get **"out of host capacity"**, Oracle has no free A1 capacity
     there right now. Try another availability domain, or try again later.
3. **Open port 3000**: the instance's subnet → Security → its security
   list → Add ingress rule: source `0.0.0.0/0`, TCP, destination port
   `3000`. Don't open 8080, 8081 or 5433.
4. **Wait for the setup to finish**:
   - Building the two images on the VM takes some minutes. The time on the
     VM is not measured yet; under emulation on the development machine
     they took about 10 minutes.
   - Then the simulator seeds its 600 synthetic people.
   - The first Airflow run reads the last 24 hours, which are empty at
     first, so the panels fill up over the first hour.

   Watch the setup log:
   ```bash
   ssh ubuntu@<public IP> 'sudo tail -f /var/log/auth-events-setup.log'
   ```
5. **Check it**: open `http://<public IP>:3000`. The dashboard opens with
   no login. On the VM:
   ```bash
   ssh ubuntu@<public IP> 'cd /opt/auth-events-pipeline && sudo docker compose ps'
   ```

## Using Airflow and Keycloak (SSH tunnel)
```bash
ssh -N -L 8081:127.0.0.1:8081 -L 8080:127.0.0.1:8080 ubuntu@<public IP>
```
Then open http://localhost:8081 (Airflow) and http://localhost:8080
(Keycloak) on your own machine. The passwords were generated on the VM and
exist only there:
```bash
ssh ubuntu@<public IP> 'sudo grep -E "^(AIRFLOW_ADMIN|KC_BOOTSTRAP_ADMIN)" /opt/auth-events-pipeline/.env'
```
Grafana's admin login is disabled on the VM. Dashboards are provisioned from
git, so it isn't needed.

## Updating and removing
- **Update** to the latest `main` (keeps `.env` and all data):
  ```bash
  ssh ubuntu@<public IP> 'sudo bash /opt/auth-events-pipeline/deploy/vm/setup.sh'
  ```
- **Remove**: terminate the instance and choose to delete its boot volume.
  Nothing else was created.

## If Grafana doesn't load
- Check that the security list allows TCP 3000 (step 3).
- On the VM, `curl -sI http://127.0.0.1:3000/login` should answer.
  - If it does, the block is between the internet and the VM.
  - Oracle's Ubuntu images ship their own iptables rules
    (`/etc/iptables/rules.v4`). Docker adds its rules for published ports
    when it starts. Check `sudo iptables -L FORWARD -n --line-numbers`.
  - This deployment hasn't been run on an Oracle VM yet, so this check
    comes from how the rules work, not from a run.

## What was tested, and what wasn't
- **Tested on the development machine** (Ubuntu 24.04, x86-64), 2026-12-24:
  - `setup.sh` from a fresh clone, with Compose 2.40.3 (the version Ubuntu
    24.04 installs);
  - only Grafana is published on 0.0.0.0;
  - anonymous viewing works, logging in is refused, and the admin API is
    refused;
  - the dashboard role's limits are applied;
  - `cloud-init.yaml` passes `cloud-init schema`;
  - both images build for arm64, and their Python packages import under
    QEMU emulation;
  - Explore redirects back to the dashboard;
  - a 30-second query sent anonymously through Grafana is cancelled after
    5.0 s, and `raw_events` is denied;
  - the fresh stack seeded its 600 synthetic people, and its first run with
    data loaded 867 events.
- **Not tested**: a real Oracle VM, including the first-boot run of
  cloud-init, the full stack on Arm hardware, and Oracle's network rules.
  **Not measured yet**: setup time, and memory and CPU on the VM.
