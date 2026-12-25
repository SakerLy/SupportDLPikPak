<div align="center">

# PikPak Downloader

**Download files and folders from PikPak with your own account, without installing the PikPak app.**

[![Release](https://img.shields.io/github/v/release/SakerLy/PikPakDownloader?color=2ea44f)](https://github.com/SakerLy/PikPakDownloader/releases)
[![Python](https://img.shields.io/badge/python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![License](https://img.shields.io/github/license/SakerLy/PikPakDownloader?color=blue)](LICENSE)
[![Last commit](https://img.shields.io/github/last-commit/SakerLy/PikPakDownloader)](https://github.com/SakerLy/PikPakDownloader/commits/main)

**English** | [Tiếng Việt](README.vi.md)

[Installation](#installation) · [Usage](#usage) · [Configuration](#configuration) · [Troubleshooting](#troubleshooting) · [Changelog](CHANGELOG.md)

</div>

---

## Features

| Feature | Details |
|---|---|
| Multiple links at once | Paste several share links, browse subfolders, pick files by number (`1-3,5`). Links with `?pwd=...` fill in their own password |
| Magnets and URLs | Paste a magnet or direct URL: PikPak fetches it to your cloud first, then the tool downloads it |
| My cloud | Browse the main account's PikPak cloud, download single files or whole folders, or move them to the trash |
| Multi-connection downloads | Splits each file into segments (up to 32 connections for files over 2 GB) and adapts segment size to your speed |
| Multiple accounts | Large files are downloaded from several accounts in parallel to add up their speed |
| Premium Transfer | Videos, zip, rar and iso files are saved to your cloud temporarily, downloaded, then the temporary copy is removed |
| Resume | If the network drops or the tool is closed, the next run continues where it stopped |
| Integrity check | Checks the size of every segment, then compares the file's GCID with PikPak's and warns on a mismatch |
| Account overview | Shows the plan, cloud storage and download traffic of each account |
| Proxy | `http`, `https`, `socks4` and `socks5`, with authentication. Covers login, API calls and downloads |
| Two languages | English and Vietnamese interface |
| Self-update | Checks for a new version at startup and updates the source with one key. If an update fails halfway, the old version is restored |

## Measured performance

From real v0.1.0 logs (Windows 11, 1 PikPak account, through a socks5 proxy):

| Batch | Files | Size | Time | Average speed | Errors |
|---|:---:|:---:|:---:|:---:|:---:|
| Images and short videos | 31 | 0.5 GB | 64 s | 8.2 MB/s | 0 |
| Images and large videos | 107 | 5.3 GB | 9 min 11 s | 9.6 MB/s | 0 |

In these measurements one account topped out at about 11 MB/s. Each extra account (menu `6`) adds roughly the same again.

---

## Installation

Requires **Python 3.11 or newer**. Dependencies are listed in [requirements.txt](requirements.txt).

### Windows

1. Install Python from https://www.python.org/downloads/ and tick **Add python.exe to PATH** on the first screen.
2. Get the source: download the [ZIP](https://github.com/SakerLy/PikPakDownloader/archive/refs/heads/main.zip) and extract it, or use Git:
   ```bat
   git clone https://github.com/SakerLy/PikPakDownloader.git
   cd PikPakDownloader
   ```
3. Open a terminal in that folder, install the dependencies and run:
   ```bat
   python -m pip install -r requirements.txt
   python main.py
   ```

Windows Terminal is recommended for correct colors and borders.

### Android (Termux)

1. Install Termux from [F-Droid](https://f-droid.org/packages/com.termux/) or [GitHub](https://github.com/termux/termux-app/releases). Avoid the Google Play build: it is outdated and package installs often fail.
2. Install the required packages and grant storage access (tap **Allow** when Android asks):
   ```bash
   pkg update && pkg upgrade -y
   pkg install -y python git build-essential
   termux-setup-storage
   ```
3. Get the source and run:
   ```bash
   git clone https://github.com/SakerLy/PikPakDownloader.git
   cd PikPakDownloader
   pip install -r requirements.txt
   python main.py
   ```

Tips:

- To see files in your gallery or file manager, set the download path to `/storage/emulated/0/Download/PikPak` in **Settings > Advanced**.
- Before a long download, run `termux-wake-lock` and turn off battery optimization for Termux so Android does not stop the tool.

### iOS / iPadOS (iSH)

iOS cannot run Python directly, so you need [iSH Shell](https://apps.apple.com/app/ish-shell/id1436902243), a Linux environment. iSH emulates the CPU and is much slower than a PC or Android device, so it suits small files.

```sh
apk update
apk add python3 py3-pip git py3-aiohttp py3-aiofiles py3-rich
pip install --break-system-packages aiohttp-socks
git clone https://github.com/SakerLy/PikPakDownloader.git
cd PikPakDownloader
python3 main.py
```

Tips:

- To make files appear in the Files app, run the commands below, pick a folder, then set the tool's download path to `/mnt/ios`:
  ```sh
  mkdir -p /mnt/ios
  mount -t ios . /mnt/ios
  ```
- Keep iSH open while downloading: iOS may suspend apps in the background.

---

## Usage

| Key | Action |
|------|-----------|
| `1` | Log in to PikPak (email, phone number or username) |
| `2` | Download from a PikPak share link, magnet or URL |
| `3` | Settings: proxy, threads, download path, timeout, language, Premium Transfer |
| `4` | Cache manager |
| `5` | View the current configuration |
| `6` | Extra accounts; test accounts and see plan, storage and traffic |
| `7` | Browse, download and delete files on your own PikPak cloud |
| `0` | Exit |

**First run:** choose `3` to change the language if you like, `1` to log in, then `2` and paste a link.

Files go to the `downloads` folder next to `main.py` by default. Characters Windows does not allow in file names (`: ? * " < > |`) become `_`.

### While downloading

- Press `Q` to cancel.
- Files that are cancelled or fail because of the network keep what was already downloaded. Download the same link again to continue from there. Files that can only use one connection (under 1 MB, or a server or device that does not support several) start over.
- Partial data sits next to the file as `.<name>.tmp` and `.<name>.tmp.ckpt`, and takes as much disk space as the full file. Delete both if you no longer want to continue. If the disk fills up, the tool removes the partial data of the file that ran out of space.

### Magnets and URLs

Paste a magnet or URL in menu `2`. The tool shows PikPak's progress; press `Q` to stop waiting (PikPak keeps going, and you can get the file later from menu `7`). These files stay in your cloud and count toward your storage. The tool does not delete them.

### Videos that do not fit on your cloud

Videos from share links are saved to your cloud before downloading, because PikPak only gives the full original file that way. If a video does not fit, the tool offers a copy converted by PikPak instead, usually 720P. It needs no cloud space, but the quality is lower than the original. The file is saved as `<name> (720P).ts` and plays in VLC or mpv.

### My cloud

In menu `7`, type a folder's ID to open it, `d` followed by IDs (`d1-3,5`) to download files or whole folders, `x` followed by IDs (`x1-3,5`) to move them to the PikPak trash, and `0` to go back. The tool lists what you picked and asks before deleting; trashed items can be restored in the PikPak app.

### Proxy

Go to `3` > `1` > **Paste proxy string** and use one of these formats:

```
socks5://user:pass@host:port
http://host:port
user:pass@host:port
host:port:user:pass
```

The tool saves it and tests HTTP, HTTPS and PikPak in turn. `socks5` is the most reliable. The GitHub update check does not use the proxy.

### Files the tool creates

| File | Contents |
|---|---|
| `config.json` | Settings and your **login token**. Do not share this file |
| `logs/` | One log per run, the last 30 are kept. Attach the log of the failing run when reporting a bug |
| `.cache/` | File lists of links, can be cleared from menu `4` |
| `cloud_temp.json` | Temporary files the tool saved to your cloud. It only ever auto-deletes files on this list |

---

## Configuration

Most settings are in menu `3`. To edit by hand, **close the tool first**, then edit `config.json`.

| Key | Default | Meaning |
|------|----------|---------|
| `language` | `"en"` | Interface language: `"en"` or `"vi"` |
| `download_path` | `"downloads"` | Where files are saved. On Windows use `/`, for example `"D:/Movies"` |
| `max_workers` | `3` | Files downloaded at the same time (1-32) |
| `concurrent_threads` | `8` | Minimum connections per file (1-64); large files use more automatically |
| `timeout` | `30` | Timeout per API request in seconds (5-600) |
| `use_cache` | `true` | Remember a link's file list so it opens faster next time |
| `force_premium_mode` | `false` | `true`: save every file to your cloud before downloading, not only videos and archives |
| `use_proxy` | `false` | Turn the proxy on or off |
| `proxy_type` | `"http"` | `"http"`, `"https"`, `"socks4"` or `"socks5"` |
| `proxy_host`, `proxy_port` | `""` | Proxy address and port |
| `proxy_username`, `proxy_password` | `""` | Proxy login, leave empty if not needed |
| `log_level` | `"INFO"` | `DEBUG`, `INFO`, `WARNING` or `ERROR`. Use `DEBUG` when you need a log for a bug report |

Do not edit `refresh_token`, `device_id`, `main_user_id` or `extra_accounts` by hand: they are login data managed by the tool. If the file is corrupted, the tool saves a copy as `config.json.bak`.

---

## Updating

The tool checks for a new version at startup. To update manually, run `git pull`, or extract the new ZIP over the old folder and keep your `config.json`.

## Troubleshooting

| Problem | Solution |
|-----|-----------|
| `'python' is not recognized...` | Reinstall Python with **Add python.exe to PATH** ticked, or use `py main.py` |
| `Could not import modules` | Run `main.py` from the folder that contains it |
| `aiohttp` fails to install on Termux | Run `pkg install build-essential` and try again |
| `No module named 'aiohttp_socks'` | Run `pip install -r requirements.txt` |
| HTTP proxy does not download | Switch to `socks5` in the proxy settings and run the proxy test |
| Checksum mismatch warning | The file may have been corrupted in transit. Delete it and download it again |
| Disk full | Free some space or move the download path to another drive |
| `Cloud Full` | The file is larger than the free space on your cloud. Delete files in menu `7` (empty the trash in the PikPak app if that is not enough), or accept the converted copy |
| `captcha_invalid` | The tool requests a new captcha token by itself. If the error stays, sign in with the PikPak app once to verify, then try again |
| Broken borders in the interface | Use Windows Terminal, or a smaller font size on phones |

## Development

```bash
python -m pip install -r requirements-dev.txt
python -m pytest
```

The tests need no network access or PikPak account.

## Credits

PikPak has no public API documentation. These parts of the tool come from other projects. The OpenList values are copied as they are; the rest is rewritten in Python.

| Project | What was taken | License |
| --- | --- | --- |
| [OpenListTeam/OpenList](https://github.com/OpenListTeam/OpenList) | Android app values (version 1.53.2, salts, SDK number) and the format of the User-Agent and device signature | AGPL-3.0 |
| [rclone/rclone](https://github.com/rclone/rclone) | How the GCID checksum is calculated | MIT |
| [Quan666/PikPakAPI](https://github.com/Quan666/PikPakAPI) | Requests for offline downloads (magnet, URL) and moving files to the trash | not stated |
| [tonyflux/pkp](https://github.com/tonyflux/pkp) | Reading the plan and monthly traffic from the quota API | GPL-3.0 |
| [An-Banyu/pickflow](https://github.com/An-Banyu/pickflow) | Checking whether a share link gives the whole file or only a preview | GPL-3.0 |

## Disclaimer

This is not an official PikPak product. You are responsible for your own tokens, data and account. The tool does not replace PikPak Premium: speed, storage and traffic still depend on your plan. Use it in line with the law and PikPak's terms of service.

Developed by **SakerLy**. License: [LICENSE](LICENSE).
