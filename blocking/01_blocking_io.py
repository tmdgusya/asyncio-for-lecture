
import threading
import time
from blocking.kernel import Kernel

# 1. 커널 인스턴스 생성
kernel = Kernel()

# 2. 소켓 생성 (기본적으로 Blocking 모드)
server_socket = kernel.create_socket()

print(f"[*] 소켓 생성 완료 (FD: {server_socket})")

# 3. 데이터 도착을 시뮬레이션하는 쓰레드
# 실제 환경에서는 네트워크 카드가 패킷을 받아서 인터럽트를 발생시키는 과정
def simulate_packet_arrival():
    print("[background] 3초 뒤에 데이터가 도착합니다...")
    time.sleep(3)
    
    # "Hello blocking world" 라는 데이터가 도착했다고 가정
    data = b"Hello blocking world"
    print(f"[background] 데이터 도착! ({len(data)} bytes)")
    
    # 커널에게 인터럽트 발생 (데이터 수신 알림)
    kernel.handle_interrupt(server_socket, data)

# 백그라운드에서 패킷 도착 시뮬레이션 시작
threading.Thread(target=simulate_packet_arrival, daemon=True).start()

# 4. 데이터 수신 (Blocking Read)
print("[*] 데이터 수신 대기 중... (Blocking)")
start_time = time.time()

# 이 호출은 데이터가 도착할 때까지 리턴하지 않고 멈춰있습니다.
received_data = kernel.recv(server_socket)

elapsed = time.time() - start_time
print(f"[*] 데이터 수신 완료: {received_data}")
print(f"[*] 소요 시간: {elapsed:.2f}초")
