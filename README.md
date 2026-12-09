# Transcript Librarian

Search everything a YouTube channel has ever said. Add channels, and the app downloads their captions
to your own computer in the background; then search finds every moment a word or quote was spoken,
plays it in place, and lets you copy a clip link or the quote.

Nothing is hosted: captions are fetched from your own connection with [yt-dlp](https://github.com/yt-dlp/yt-dlp)
and stored in a SQLite file in `%LOCALAPPDATA%\TranscriptLibrarian` (or `~/TranscriptLibrarian`; set `TL_DATA` to move it).

## Use it
Double-click `TranscriptLibrarian.exe`. A browser tab opens at http://127.0.0.1:8765 (or the next free port). Close the console window to quit.
Windows may warn about an unrecognised app the first time: choose **More info → Run anyway**.

## Develop
```
python -m venv .venv && .venv\Scripts\pip install -r requirements.txt
.venv\Scripts\python app.py        # run
.venv\Scripts\python test_library.py   # self-check
build.bat                           # -> dist\TranscriptLibrarian.exe
```
