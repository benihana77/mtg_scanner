# Scanning station Pi: bench test setup (M3a)

The Pi 4 runs the station web app and shows it full screen on the Touch Display 2. Until go-live
it works in dev mode on the development copy of the database (`mtg_inventory_dev`) with its own
login (`mtg_station`), which can open no other database, and it has no ManaPool token, so even a
misconfigured Pi cannot touch live inventory or the store. Steps marked **(you)** are physical or
need the router; the rest are commands.

## 1. Flash the SD card (you)

1. Install **Raspberry Pi Imager** on the home computer and put the SD card in.
2. Device: *Raspberry Pi 4*. OS: *Raspberry Pi OS (64-bit)*, the current one with the desktop
   (not Lite, not Legacy).
3. When it offers OS customisation, choose *Edit settings*:
   - hostname `mtg-station`
   - a username and password of your choice
   - your Wi-Fi (or skip it and use Ethernet), and your time zone and keyboard layout
   - *Services*: enable SSH. With *Allow public-key authentication only* and the home computer's
     public key, the home computer can run the remaining steps for you.
4. Write the card, put it in the Pi.

## 2. Wire the display and boot (you)

1. With the Pi unplugged, connect the Touch Display 2's flat cable to the Pi's **DISPLAY** port
   (the connector next to the HDMI ports, not the CAMERA one by the audio jack), contacts as the
   display's guide shows, and its power leads to the Pi's 5 V and GND pins.
2. Plug in the numpad and the official 5.1 V 3 A supply. The desktop appears in portrait.
3. Turn it to landscape: *Menu → Preferences → Control Centre → Screens* (on older images
   *Screen Configuration*), DSI-1 → Orientation → 90° or 270°, whichever puts the ribbon cable
   where it suits the stand, then Apply. Touch follows the rotation; check by tapping a menu.

## 3. Reserve the home computer's address (you)

The Pi reaches the database at the home computer's address (now `192.168.0.159`, from DHCP). Make
the router always give it that address, so the Pi keeps finding it:

1. Open the router's admin page (usually `http://192.168.0.1`, the password is on the router's
   label unless you changed it).
2. Find *DHCP reservation* (also called *Address reservation*, *Static lease* or *Fixed IP*; often
   under LAN or DHCP settings).
3. Pick the home computer from the list of connected devices (or enter its MAC address:
   `ip link` on it shows it next to the network card), give it `192.168.0.159`, save.
4. Optionally do the same for the Pi, so its page has a fixed address for other devices.

The home computer is a VM, so the MAC to reserve is the VM's network card, which is the one the
router lists with `192.168.0.159`.

## 4. The Pi's login and `.env` (home computer)

From the home computer's checkout (it hosts the database container):

```bash
python -m tools.dev_db pi-login --db-host 192.168.0.159 --write-env dev/pi.env
```

This creates the `mtg_station` login with a random password, lets it open only
`mtg_inventory_dev` (CONNECT on every other database is revoked from PUBLIC; the store's own
`mtg_admin` is a superuser, so the TUI and cron jobs are not affected), and writes the Pi's `.env`
to `dev/pi.env`: dev mode, the dev copy, the Pi's login, no ManaPool or Pushover keys.
`python -m tools.dev_db refresh --replace` re-grants it on every fresh copy. Running `pi-login`
again changes the password (copy the new file to the Pi).

## 5. Checkout, deck and setup (Pi)

```bash
git clone https://github.com/benihana77/mtg_scanner.git ~/mtg_scanner
cd ~/mtg_scanner
```

Copy the `.env` and the NEO-40 fake deck from the home computer (run on the home computer;
`<user>` is the Pi's username):

```bash
scp dev/pi.env <user>@mtg-station.local:mtg_scanner/.env
rsync -a dev/decks/NEO-40 <user>@mtg-station.local:mtg_scanner/dev/decks/
```

Then on the Pi:

```bash
deploy/pi/setup.sh
sudo reboot
```

`setup.sh` installs Chromium and the camera library, builds `venv`, checks `.env` (dev mode, the
dev copy, the Pi's login, no ManaPool key) and that the database answers, installs the
`mtg-station` service (started at boot), and sets the desktop to log in at boot, never blank, and
open the station page full screen. It is safe to run again after a `git pull`.

After the reboot the station page fills the screen. Useful commands on the Pi:

```bash
systemctl status mtg-station           # is it running
journalctl -u mtg-station -f           # its output
sudo systemctl restart mtg-station     # after a git pull or an .env change
```

To leave the full-screen page, plug in a keyboard and press `Alt+F4` (it opens again within a few
seconds; `pkill -f kiosk.sh` first stops that until the next boot).

## 6. Mounting (you)

Fit the heatsinks to the Pi 4's chips (the largest on the processor) and the fan on the 5 V and
GND pins next to the display's power leads, blowing onto the heatsink. Screw the Pi onto the
standoffs on the back of the display. No case unless the speed test shows throttling.

## 7. Numpad check (you, with the station page)

Tap **Keys** in the top bar and press each numpad key in turn; the key-test panel shows the code
each key sends and the action it is mapped to. The expected map is in `config/scanner.toml` `[keys]`.

## 8. Speed test

With a NEO session scanning the fake deck, the station measures itself:

```bash
curl -s http://mtg-station.local:8000/api/timings | python3 -m json.tool
```

`detect`, `preview` and `frame_work` are per frame, `warp`, `hash_rank` and `settle_to_match` per
card, `page_show` is the page's time from receiving a match to drawing its card image,
`page_frame` the page's 95th-percentile time between drawn frames (about 17 ms is smooth).
`health` has the processor temperature and the firmware's throttling flags.

The same steps without the web app, as fast as the Pi can go:

```bash
venv/bin/python -m scanner.bench dev/decks/NEO-40
venv/bin/python -m scanner.bench dev/decks/NEO-40 --detect-width 768
```

Target (Section 4): the match on screen about 1 s after the card settles.
