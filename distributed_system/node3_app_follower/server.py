import os
import grpc
from concurrent import futures
import time
import sys
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "proto")))

from distributed_system.proto import distributed_pb2 as pb2
from distributed_system.proto import distributed_pb2_grpc as pb2_grpc

class RaftServicer(pb2_grpc.RaftServiceServicer):

    def RequestVote(self, request, context):
        # Always grant vote (mock)
        return pb2.RequestVoteReply(
            _from=request._to,     # maps to protobuf 'from'
            to=request._from,      # maps to protobuf 'to'
            term=request.term,
            voteGranted=True
        )

    def AppendEntries(self, request, context):
        # Print replicated entries
        for entry in request.entries:
            print(f"Follower received entry: {entry.data}")
        return pb2.AppendEntriesReply(
            _from=request._to,     # maps to protobuf 'from'
            to=request._from,      # maps to protobuf 'to'
            term=request.term,
            entryAppended=True,
            matchIndex=request.commitIndex
        )

def serve(port):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=5))
    pb2_grpc.add_RaftServiceServicer_to_server(RaftServicer(), server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    print(f"Raft Follower running on port {port}...")
    try:
        while True:
            time.sleep(86400)
    except KeyboardInterrupt:
        server.stop(0)

if __name__ == "__main__":
    port = sys.argv[1] if len(sys.argv) > 1 else "50053"
    serve(port)

