from nio import AsyncClient
import asyncio
import os

from alerting_enabled import alerts_enabled


async def matrix_send(msg):
    if not alerts_enabled():
        print("Alerting disabled (OPENINSIDER_ALERTS_ENABLED not set); skipping Matrix send.")
        return

    client = AsyncClient("https://matrix.org", "@argentaris:matrix.org")
    password = os.environ.get("ARGENTARIS_MATRIX_PASSWORD")
    if not password:
        raise Exception("No password provided")

    print(await client.login(password))

    await client.room_send(
        room_id="!HpzXJjByKYoKEcoQrD:matrix.org",
        message_type="m.room.message",
        content={"msgtype": "m.text", "body": msg},
    )

    await client.close()


if __name__ == "__main__":
    asyncio.get_event_loop().run_until_complete(matrix_send("""See, this works!"""))
