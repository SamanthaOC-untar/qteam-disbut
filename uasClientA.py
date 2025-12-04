#
# QTeam Quiz Client using AsyncIO
# Modified from
# 1. EchoClient.py 
# 2. ClientAsyn.py
#

import asyncio 
import socket
import argparse

BUF_SIZE = 2048



async def echo_client(host, port, hostname):
    server_address = (host, port)
    print("Connecting to %s port %s" % server_address)

    reader, writer = await asyncio.open_connection(host, port)

    try:
        data = await reader.read(BUF_SIZE)
        if data:
            welcome = data.decode()
            print(welcome)
        message = str(input("\n %s: " % hostname))
        while message != 'q':
            writer.write(message.encode('utf-8'))
            await writer.drain()

            data = await reader.read(BUF_SIZE)
            if not data:
                print("Server closed the connection.")
                break

            response = data.decode()
            print("\n%s" % response)

            message = str(input("\n %s: " % hostname))

    except Exception as e:
        print("Exception: %s" % str(e))
    finally:
        print("Closing connection to the server")
        writer.close()
        await writer.wait_closed()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='AsyncIO Socket Quiz Client')
    parser.add_argument('--host', action="store", dest="host", required=True)
    parser.add_argument('--port', action="store", dest="port", type=int, required=True)
    given_args = parser.parse_args()
    host = given_args.host
    port = given_args.port

    hostname = socket.gethostname()

    asyncio.run(echo_client(host, port, hostname))
