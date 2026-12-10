# Networks Project

Real-time client-server messaging system for CSEN 503.

See [the design and performance report](CSEN503_Messaging_Project_Report.pdf) for the protocol design, selected features, and benchmark results.

## Run it on the laptop

Open two PowerShell/Terminal windows in this folder. Keep both open.

In the first window, start the messaging server:

```powershell
py server\server.py
```

In the second window, make the web page available:

```powershell
py -m http.server 8000 --bind 0.0.0.0
```

On the laptop, open `http://localhost:8000` in a browser.

## Use phones on the same Wi-Fi

Find the laptop's Wi-Fi IPv4 address by running `ipconfig` in another Terminal window. On each phone, open `http://LAPTOP-IP:8000` (replace `LAPTOP-IP` with that address). The phone and laptop must be on the same Wi-Fi or hotspot.

## Accounts and chats

- The first time, enter a username and password and choose **Create account**.
- Later, use the same username and password with **Log in**.
- Choose JSON or the custom format before logging in; each client can choose either one.
- To start a private chat, choose **Chat with someone by username** and enter the other person's username exactly.
- To make a group, choose **Create a group chat**, enter a group name, then enter the other registered usernames separated by commas. The creator is added automatically.
- To add someone later, select the group and choose **Add a person to the selected group**.

Passwords are stored as salted scrypt hashes. Accounts, groups, messages, and delivery records are stored in `chat.db`.

## Server metrics

Open `http://LAPTOP-IP:8080/metrics` to see the current metrics as JSON. The web page uses this endpoint to find online usernames.

## Useful checks

Run protocol tests from this folder with `python -m unittest -v test_protocols`. Run database tests with `pytest tests/test_db.py -v`. The server integration script in `tests/test_server.py` requires the server to be running first; run it with `python tests/test_server.py`.

## Project report

[Open the project report (PDF)](CSEN503_Messaging_Project_Report.pdf)