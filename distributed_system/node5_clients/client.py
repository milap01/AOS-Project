# import grpc
# from distributed_system.proto import distributed_pb2 as pb2
# from distributed_system.proto import distributed_pb2_grpc as pb2_grpc

# def main():
#     channel = grpc.insecure_channel("localhost:50051")  # Leader
#     stub = pb2_grpc.ClientServiceStub(channel)

#     # Login
#     login_resp = stub.Login(pb2.LoginRequest(username="admin", password="pass"))
#     print("Login:", login_resp.success, "Token:", login_resp.token)

#     # Post data
#     data = input("Enter the Text")
#     post_resp = stub.Post(pb2.PostRequest(token=login_resp.token, type="doc", data=data))
#     print("Post:", post_resp.message)

#     # Get entries
#     get_resp = stub.Get(pb2.GetRequest(token=login_resp.token, type="doc"))
#     print("Current log entries:")
#     for entry in get_resp.entries:
#         print(entry.id, entry.data)

# if __name__ == "__main__":
#     main()

# import grpc
# from distributed_system.proto import distributed_pb2 as pb2
# from distributed_system.proto import distributed_pb2_grpc as pb2_grpc

# def listen_updates():
#     channel = grpc.insecure_channel("localhost:50051")
#     stub = pb2_grpc.ClientServiceStub(channel)

#     request = pb2.StreamRequest(token="token123", document_id="doc1")
#     for update in stub.StreamUpdates(request):
#         print(f"[Realtime] {update.sender}: {update.data} (index={update.log_index})")

# if __name__ == "__main__":
#     listen_updates()


import asyncio
import grpc
from distributed_system.proto import distributed_pb2 as pb2
from distributed_system.proto import distributed_pb2_grpc as pb2_grpc

SERVER_ADDRESS = "localhost:50051"
TOKEN = "token123"
DOCUMENT_ID = "doc1"

async def listen_updates(stub):
    """Continuously listen to real-time updates from the server."""
    request = pb2.StreamRequest(token=TOKEN, document_id=DOCUMENT_ID)
    async for update in stub.StreamUpdates(request):
        print(f"[Realtime] {update.sender}: {update.data} (index={update.log_index})")

async def send_posts(stub):
    """Read input from user and send it to the server as posts."""
    while True:
        try:
            data = await asyncio.get_event_loop().run_in_executor(None, input, "> ")
            if data.strip() == "":
                continue
            request = pb2.PostRequest(token=TOKEN, type="text", data=data)
            response = await stub.Post(request)
            if response.success:
                print(f"[Sent] {data}")
            else:
                print(f"[Error] {response.message}")
        except KeyboardInterrupt:
            print("\n[Client] Stopped sending posts.")
            break

async def main():
    async with grpc.aio.insecure_channel(SERVER_ADDRESS) as channel:
        stub = pb2_grpc.ClientServiceStub(channel)
        # Run listener and sender concurrently
        await asyncio.gather(
            listen_updates(stub),
            send_posts(stub)
        )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[Client] Exiting.")

