
import threading
import time
from blocking.kernel import Kernel

# 1. 커널 인스턴스 생성
kernel = Kernel()

# 2. 서버 소켓 생성 및 리스닝
server_socket = kernel.create_socket()
kernel.listen(server_socket)

print(f"[*] 서버 시작 (FD: {server_socket})")

# 연결된 클라이언트를 처리하는 핸들러 (Thread)
class ConnectionHandler(threading.Thread):
    def __init__(self, client_fd, client_addr):
        super().__init__()
        self.client_fd = client_fd
        self.client_addr = client_addr
        self.daemon = True # 메인 스레드 종료 시 함께 종료

    def run(self):
        print(f"[*] [{self.client_addr}] 클라이언트 핸들링 스레드 시작 (FD: {self.client_fd})")
        
        try:
            # 데이터 수신 (Blocking Read)
            # 이 스레드는 여기서 Block 되지만, 다른 클라이언트는 다른 스레드에서 처리됨
            data = kernel.recv(self.client_fd)
            print(f"[*] [{self.client_addr}] 데이터 수신: {data}")
            
            # 처리 시간 시뮬레이션 (e.g. DB 쿼리 등)
            time.sleep(1) 
            print(f"[*] [{self.client_addr}] 처리 완료")
            
        except Exception as e:
            print(f"[!] [{self.client_addr}] 에러 발생: {e}")

# 3. 클라이언트 접속 시뮬레이션 (백그라운드)
def simulate_clients():
    # 클라이언트 1: 접속 후 1초 뒤 데이터 전송
    def client_1():
        time.sleep(1)
        # 커널 내부 함수를 써서 접속 시뮬레이션
        client_fd = kernel._simulate_new_connection(server_socket, "192.168.0.101")
        time.sleep(1)
        kernel.handle_interrupt(client_fd, b"Client 1 Data")

    # 클라이언트 2: 접속 후 3초 뒤 데이터 전송
    def client_2():
        time.sleep(2)
        client_fd = kernel._simulate_new_connection(server_socket, "192.168.0.102")
        time.sleep(3)
        kernel.handle_interrupt(client_fd, b"Client 2 Data")
        
    threading.Thread(target=client_1, daemon=True).start()
    threading.Thread(target=client_2, daemon=True).start()

# 시뮬레이터 시작
simulate_clients()

# 4. 메인 서버 루프 (Accept Loop)
print("[*] 클라이언트 연결 대기 중... (Accept Loop)")
try:
    while True:
        # 클라이언트 연결 수락 (Blocking)
        # 연결이 들어올 때까지 여기서 대기
        client_fd, client_addr = kernel.accept(server_socket)
        print(f"[*] 새로운 연결 수락: {client_addr} (FD: {client_fd})")
        
        # Thread Per Connection: 각 연결마다 새로운 스레드 생성
        handler = ConnectionHandler(client_fd, client_addr)
        handler.start()
        
except KeyboardInterrupt:
    print("\n[*] 서버 종료")
