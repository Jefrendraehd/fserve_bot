import asyncio
from irc_client import IRCFServeBot

def main():
    bot = IRCFServeBot()
    try:
        asyncio.run(bot.run())
    except KeyboardInterrupt:
        print("\nShutting down FServe.")

if __name__ == "__main__":
    main()
