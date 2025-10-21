import grpc
from concurrent import futures
from distributed_system.proto import distributed_pb2 as pb2
from distributed_system.proto import distributed_pb2_grpc as pb2_grpc
# from . import distributed_pb2 as distributed__pb2


class LLMServicer(pb2_grpc.LLMServiceServicer):
    def GetLLMAnswer(self, request, context):
        answer = f"LLM answer for query: '{request.query}'"
        return pb2.LLMResponse(requestId=request.requestId, answer=answer)

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=5))
    pb2_grpc.add_LLMServiceServicer_to_server(LLMServicer(), server)
    server.add_insecure_port('[::]:50052')
    server.start()
    print("LLM Server running on 50052")
    server.wait_for_termination()

if __name__ == "__main__":
    serve()
