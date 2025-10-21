# import grpc
# from concurrent import futures
# from distributed_system.proto import distributed_pb2 as pb2
# from distributed_system.proto import distributed_pb2_grpc as pb2_grpc

# raft_followers = ["localhost:50053", "localhost:50054"]
# log_entries = []

# class ClientServicer(pb2_grpc.ClientServiceServicer):
#     def Login(self, request, context):
#         token = "token123" if request.username else ""
#         return pb2.LoginResponse(success=bool(token), token=token)

#     def Post(self, request, context):
#         log_entries.append(request.data)
#         # AppendEntries RPC to followers
#         for follower in raft_followers:
#             # For simplicity, just print simulated replication
#             print(f"Replicating '{request.data}' to follower {follower}")
#         return pb2.StatusResponse(success=True, message="Posted and replicated")

#     def Get(self, request, context):
#         entries = [pb2.Entry(id=str(i), data=data) for i, data in enumerate(log_entries)]
#         return pb2.GetResponse(success=True, entries=entries)

# def serve():
#     server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
#     pb2_grpc.add_ClientServiceServicer_to_server(ClientServicer(), server)
#     server.add_insecure_port('[::]:50051')
#     server.start()
#     print("App Leader running on 50051")
#     server.wait_for_termination()

# if __name__ == "__main__":
#     serve()

# import grpc
# import asyncio
# from concurrent import futures
# from distributed_system.proto import distributed_pb2 as pb2
# from distributed_system.proto import distributed_pb2_grpc as pb2_grpc

# raft_followers = ["localhost:50053", "localhost:50054"]
# log_entries = []

# class ClientServicer(pb2_grpc.ClientServiceServicer):
#     def __init__(self):
#         # Each client gets its own asyncio.Queue for receiving updates
#         self.subscribers = []
#         self.loop = asyncio.get_event_loop()

#     def Login(self, request, context):
#         token = "token123" if request.username else ""
#         return pb2.LoginResponse(success=bool(token), token=token)

#     def Post(self, request, context):
#         # Append to local log
#         log_entries.append(request.data)

#         # Simulate Raft replication
#         for follower in raft_followers:
#             print(f"Replicating '{request.data}' to follower {follower}")

#         # Notify all subscribers asynchronously
#         for queue in self.subscribers:
#             self.loop.call_soon_threadsafe(queue.put_nowait, request.data)

#         return pb2.StatusResponse(success=True, message="Posted and replicated")

#     def Get(self, request, context):
#         entries = [pb2.Entry(id=str(i), data=data) for i, data in enumerate(log_entries)]
#         return pb2.GetResponse(success=True, entries=entries)

#     async def _stream_updates(self, queue, context):
#         """Internal helper to yield updates as they arrive."""
#         index = len(log_entries)
#         try:
#             # Send all previous entries first
#             for i, data in enumerate(log_entries):
#                 yield pb2.StreamUpdate(document_id="doc1", sender="leader", data=data, log_index=i)
#             # Then send new ones as they appear
#             while True:
#                 data = await queue.get()
#                 index += 1
#                 yield pb2.StreamUpdate(document_id="doc1", sender="leader", data=data, log_index=index)
#         except asyncio.CancelledError:
#             print("Client stream closed.")

#     def StreamUpdates(self, request, context):
#         """Main gRPC streaming RPC method."""
#         queue = asyncio.Queue()
#         self.subscribers.append(queue)

#         async def generator():
#             async for update in self._stream_updates(queue, context):
#                 yield update

#         try:
#             return generator()
#         finally:
#             self.subscribers.remove(queue)

# def serve():
#     # Create an asyncio-compatible gRPC server
#     loop = asyncio.get_event_loop()
#     server = grpc.aio.server()  # Use asyncio gRPC server for streaming support
#     pb2_grpc.add_ClientServiceServicer_to_server(ClientServicer(), server)
#     server.add_insecure_port('[::]:50051')
#     loop.run_until_complete(server.start())
#     print("App Leader running on 50051 with real-time streaming enabled.")
#     loop.run_until_complete(server.wait_for_termination())

# if __name__ == "__main__":
#     serve()


import asyncio
import grpc
from distributed_system.proto import distributed_pb2 as pb2
from distributed_system.proto import distributed_pb2_grpc as pb2_grpc

raft_followers = ["localhost:50053", "localhost:50054"]
log_entries = []

class ClientServicer(pb2_grpc.ClientServiceServicer):
    def __init__(self):
        self.subscribers = []

    async def Login(self, request, context):
        token = "token123" if request.username else ""
        return pb2.LoginResponse(success=bool(token), token=token)

    async def Post(self, request, context):
        log_entries.append(request.data)
        # Simulate Raft replication
        for follower in raft_followers:
            print(f"Replicating '{request.data}' to follower {follower}")
        # Notify all subscribers
        for queue in self.subscribers:
            await queue.put(request.data)
        return pb2.StatusResponse(success=True, message="Posted and replicated")

    async def Get(self, request, context):
        entries = [pb2.Entry(id=str(i), data=data) for i, data in enumerate(log_entries)]
        return pb2.GetResponse(success=True, entries=entries)

    async def StreamUpdates(self, request, context):
        """Async streaming for clients."""
        queue = asyncio.Queue()
        self.subscribers.append(queue)
        index = len(log_entries)

        try:
            # Send previous entries first
            for i, data in enumerate(log_entries):
                yield pb2.StreamUpdate(document_id="doc1", sender="leader", data=data, log_index=i)
            # Stream new entries as they arrive
            while True:
                data = await queue.get()
                index += 1
                yield pb2.StreamUpdate(document_id="doc1", sender="leader", data=data, log_index=index)
        finally:
            self.subscribers.remove(queue)


async def serve():
    server = grpc.aio.server()
    pb2_grpc.add_ClientServiceServicer_to_server(ClientServicer(), server)
    server.add_insecure_port("[::]:50051")
    await server.start()
    print("App Leader running on 50051 (async, real-time streaming enabled)")
    await server.wait_for_termination()

if __name__ == "__main__":
    asyncio.run(serve())
