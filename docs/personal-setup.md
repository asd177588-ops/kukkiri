# Personal machine setup

This is the runbook for the PikPak queue on this fork (`asd177588-ops/kukkiri`). One worker, model `kiyo-ltx-v1.2`, one video at a time. The daily command is also in the README under Personal setup.

A reboot of the **same** machine keeps the disk. Skip to [Start the worker](#start-the-worker) after the checks there pass. A **new** machine (new rental, destroyed instance, empty disk) needs every step below. Nothing in this file is a secret. Do not commit `rclone.conf`, `/root/work/state.json`, or the weights cache.

## What is not in git

| Path | What it is | If it is gone |
|---|---|---|
| `/workspace/kukkiri` | this repo | `git clone` again |
| `/workspace/kukkiri/.venv` | kukkiri and its packages, about 10 GB | `./install.sh` |
| `~/.cache/kukkiri/weights` | models, about 17 GB for kiyo-ltx-v1.2 | first `restore` downloads them |
| `/root/.config/rclone/rclone.conf` | PikPak login | `rclone config` again |
| `/root/work/state.json` | videos already processed | pull the copy in the process queue, or those videos are downloaded and restored again |
| `/root/.config/gh` | GitHub login, only for `git push` | `gh auth login` again |

After each video, the worker overwrites `state.json` in the process queue (`--source`, usually `pikpak:LTX/queue/state.json`). On a new disk, pull that file before starting the worker:

```bash
mkdir -p /root/work
rclone copyto "pikpak:LTX/queue/state.json" /root/work/state.json
```

`state.json` is not a video, so the worker does not download it with the queue. It is small and has no passwords.

## 1. System tools

The box needs an NVIDIA driver 580 or newer, Python 3.12, ffmpeg, and about 30 GB free before the first video (10 GB venv + 17 GB weights, plus room for one source and one output).

```bash
nvidia-smi
python3 --version
ffmpeg -version | head -1
df -h /
sudo apt update
sudo apt install -y python3-venv python3-dev build-essential ffmpeg curl
```

Install rclone (the worker calls the `rclone` command, remote name `pikpak`):

```bash
curl https://rclone.org/install.sh | sudo bash
rclone version
```

## 2. Log in to PikPak with rclone

```bash
rclone config
```

Answer the prompts:

1. `n` for a new remote.
2. Name: `pikpak` (the worker's default `--remote`).
3. Storage: `pikpak`.
4. `user`: the PikPak account email.
5. `pass`: the PikPak password (rclone stores it obscured).
6. Advanced config: `n`.
7. Keep the remote: `y`.

Check that the queue is visible. This must print file names, not an auth error:

```bash
rclone lsf "pikpak:LTX/queue" --files-only | head
```

The config file is `/root/.config/rclone/rclone.conf`. It holds the password and the session token. Leave it on the machine. Do not commit it.

## 3. Clone and install kukkiri

```bash
git clone https://github.com/asd177588-ops/kukkiri.git /workspace/kukkiri
cd /workspace/kukkiri
./install.sh
```

`./install.sh` creates `.venv`, installs PyTorch and kiyo-ltx's packages, and installs this checkout into that venv. Run it again after a later `git pull` so the running `kukkiri` binary matches the repo. Do not commit `.venv`.

There is no separate `/root/kukkiri` install. If that path is missing, the worker falls back to `/workspace/kukkiri/.venv/bin/kukkiri`. Point `--kukkiri` at the checkout path so the fallback is unnecessary.

Weights are not in git. The first restore with `--model kiyo-ltx-v1.2` downloads about 17 GB into `~/.cache/kukkiri/weights` and builds GPU engines there. Later restores on the same disk reuse that folder.

## 4. GitHub login (only to push)

The worker does not need this. Use it when you want `git push` from the box:

```bash
gh auth login --web --hostname github.com --git-protocol https
```

Open the device URL it prints, enter the code, and approve it as `asd177588-ops`. Push with:

```bash
git -c credential.helper='!gh auth git-credential' push origin HEAD
```

## 5. Start the workers

Start both processes. Do not start a second restore. One restore already fills the RTX 5090. The transfer process is the only one that runs rclone, and it runs one rclone command at a time.

```bash
cd /workspace/kukkiri
python3 scripts/pikpak_ltx_worker.py \
  --role transfer \
  --source /LTX/queue --dest /LTX \
  --kukkiri /workspace/kukkiri/.venv/bin/kukkiri \
  --model kiyo-ltx-v1.2
python3 scripts/pikpak_ltx_worker.py \
  --role restore \
  --source /LTX/queue --dest /LTX \
  --kukkiri /workspace/kukkiri/.venv/bin/kukkiri \
  --model kiyo-ltx-v1.2
```

- Incoming videos: `pikpak:LTX/queue`, copied to `/root/work/input`.
- Finished videos: uploaded to `pikpak:LTX`, then the local source and the local result are deleted.
- History: `/root/work/state.json`. Paths listed there are not downloaded again.
- A file with no mosaic, or one that fails restore 3 times, is recorded as skipped and deleted too.
- Logs from this process are the terminal you started it in. kukkiri's own log is `~/.cache/kukkiri/logs/kukkiri-*.log`.
- `remaster: 2.2%` means 2.2% of the frames have been written. Time follows how many frames have mosaic, and 4K is slower than 1080p.
- A failed or stalled rclone command is logged and the next poll continues. Files already on disk are still restored. A quiet upload is stopped with SIGTERM first, so an unfinished PikPak ticket can be cancelled. A rename to `name(1)` before the bytes move waits 2 minutes and does not use an upload attempt.

Stop it with Ctrl+C in that terminal. That interrupts the video that is restoring. Start the same command again afterwards. kukkiri resumes a long restore from the last finished part when the output path is unchanged.

## Same disk, after a reboot

```bash
test -x /workspace/kukkiri/.venv/bin/kukkiri && echo venv-ok
rclone lsf "pikpak:LTX/queue" --files-only | head
test -f /root/work/state.json && echo history-ok
test -d ~/.cache/kukkiri/weights/ltx-v1.2 && echo weights-ok
```

If all four succeed, start the worker. Do not run `./install.sh` or `rclone config` again. If `rclone lsf` fails auth, repeat [Log in to PikPak](#2-log-in-to-pikpak-with-rclone). If the venv binary is missing, repeat [Clone and install](#3-clone-and-install-kukkiri). If `state.json` is missing, copy `pikpak:LTX/queue/state.json` to `/root/work/state.json` first. Without that file the queue is processed from scratch.
