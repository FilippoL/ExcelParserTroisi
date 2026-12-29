# ExcelParserTroisi

A small Telegram bot that takes cinema box-office Excel files, aggregates takings, attendance and average ticket price per cinema and film, and sends back a PDF report. Bot messages are in Italian.

## Status

Finished one-off tool from February 2024, not maintained.

## Stack

Python, python-telegram-bot, pandas, matplotlib (with LaTeX text rendering), pyautogui, tg-tqdm.

## Run

Not verified. There is no requirements file.

- Windows is assumed: the script uses `os.startfile` and `pyautogui` to open and re-save the Excel files.
- A LaTeX installation is needed, because `text.usetex` is enabled.
- Put your bot token in a file named `TOKEN` in the working directory. Do not commit it.

```bash
python telegramBotExcel.py
```

The bot deletes every non-`.py` file in its working directory after building a report, including `TOKEN`, so run it from a dedicated folder and recreate the file before restarting.

Commands in the chat: `/start`, `/aiuto` (help), `/status`, `/analizza` (build the report), `/mario` (a joke). Send the `.xlsx` files as documents first.

## Layout

Everything is in `telegramBotExcel.py`.
