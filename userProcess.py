import sys
import os
import socket
import random
import json
import time
from daChain import Transaction, Wallet, UTXO, hashing  # daChain.py의 클래스 활용

# 사용자 노드 클래스
class UserProcess:
    def __init__(self):
        if len(sys.argv) > 1:                       # 사용자 노드 간 구분을 위한 ID
            self.user_id = f"User-{sys.argv[1]}"    # py userProcess.py 1 -> ID: User-1
        else:
            self.user_id = "User-Unknown"           # 번호를 안 적고 실행했을 때의 기본값

        # 파일에서 풀 노드들의 포트 목록 가져오기
        self.known_nodes = []
        config_file = "node_config.json"
        
        if os.path.exists(config_file):
            try:
                with open(config_file, "r") as f:
                    self.known_nodes = json.load(f)
            except Exception as e:
                print(f"[{self.user_id}] 노드 정보 불러오기 실패: {e}")
                sys.exit(1)

        # 전체 참여자 지갑 로드 
        self.all_wallets = []
        self.wallet_map = {}    # { 'pubKHash': wallet_obj } 형태의 딕셔너리

        key_file = "all_user_keys.json"
        if os.path.exists(key_file):
            with open(key_file, "r") as f:
                keys_list = json.load(f)
            # 파일의 Hex 키를 다시 지갑 객체로 복원
            for k_hex in keys_list:
                w = Wallet(private_key_hex = k_hex)
                self.all_wallets.append(w)
                self.wallet_map[w.get_pubKHash()] = w   # 해시로 지갑 찾기용
        else:
            print(f"[{self.user_id}] 에러: '{key_file}' 파일이 없음. 'daChain.py'를 먼저 실행하시오.")
            sys.exit(1)

        self.utxo_pool = {} # 로컬 UTXO 집합 초기화

    # 풀 노드에게 UTXO를 요청하고 받아오는 함수
    def fetch_utxos(self):
        if not self.known_nodes: 
            return None
        
        target_port = random.choice(self.known_nodes)
        
        # 응답받을 임시 서버 소켓 열기
        try:
            temp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            temp_sock.bind(('127.0.0.1', 0))
            temp_sock.listen(1)
            _, my_temp_port = temp_sock.getsockname()
            
            # 요청 전송
            req_msg = {
                'type': 'req_utxo',
                'sender': self.user_id,
                'content': {'reply_port': my_temp_port}
            }
            
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(1)
            s.connect(('127.0.0.1', target_port))
            s.sendall(json.dumps(req_msg).encode('utf-8'))
            s.close()
            
            # 응답 대기 
            temp_sock.settimeout(3) 
            conn, addr = temp_sock.accept()
            data = conn.recv(65536 * 10) 
            
            if data:
                msg = json.loads(data.decode('utf-8'))
                if msg['type'] == 'res_utxo':
                    # 받은 데이터로 내 장부 갱신
                    self.update_local_utxo(msg['content'])
                    conn.close()
                    temp_sock.close()
                    return target_port
            conn.close()
            
        except Exception as e:
            # print(f"[{self.user_id}] Fetch failed: {e}")
            pass
        finally:
            temp_sock.close()
            
        return None

    # 로컬 UTXO 집합 갱신 함수
    def update_local_utxo(self, global_utxo_list):
        self.utxo_pool = {} # 초기화
        for u in global_utxo_list:
            pkh = u['pubKHash']
            
            if pkh in self.wallet_map:
                if pkh not in self.utxo_pool: 
                    self.utxo_pool[pkh] = []
                
                utxo_obj = UTXO(u['txid'], u['index'], u['portion'], u['assetID'])
                self.utxo_pool[pkh].append(utxo_obj)

    # 랜덤 트랜잭션 생성
    def create_random_transaction(self):
        # 거래 가능한 자산 찾기
        assets_held = {}
        for pkh, utxos in self.utxo_pool.items():
            for utxo in utxos:
                if utxo.assetID not in assets_held:
                    assets_held[utxo.assetID] = []
                assets_held[utxo.assetID].append( {"pubKHash": pkh, "utxo": utxo} )

        if not assets_held:
            return None
        
        # 자산 하나 랜덤 선택
        selected_asset_id = random.choice(list(assets_held.keys()))
        potential_inputs = assets_held[selected_asset_id]

        # 이 자산의 지분을 소유한 전체 중 1 ~ 3명을 랜덤하게 선택하여 몇 개의 UTXO를 합칠지 결정
        num_inputs = random.randint(1, min(3, len(potential_inputs)))
        selected_items = random.sample(potential_inputs, num_inputs)

        senders_pkh_set = set(item["pubKHash"] for item in selected_items)      # 지분 매매자 목록        
        total_portion = sum(item["utxo"].portion for item in selected_items)    # 지분율 총합

        # 새로운 보유자(들)의 수를 랜덤하게 선택 (매매자 목록에 포함되지 않은 사람 중에서만 선택)
        potential_receivers = [w for w in self.all_wallets if w.get_pubKHash() not in senders_pkh_set]
        if not potential_receivers: 
            return None
        
        # 받는 사람 수는 보낼 지분율 총합을 넘을 수 없음
        # 예: 지분이 2밖에 없으면 최대 2명한테만 보낼 수 있음
        max_receivers = min(3, len(potential_receivers), total_portion)
        
        if max_receivers < 1: 
            return None # 나눠줄 지분이 없거나 받을 사람이 없음
        
        # 1명 ~ 3명 (단, 후보 수보다 많을 순 없음)
        num_receivers = random.randint(1, max_receivers)
        receivers = random.sample(potential_receivers, num_receivers)

        portions = self.split_portion_randomly(total_portion, num_receivers)    # 새로운 보유자(들)에게 지분율 배정

        # 트랜잭션 객체 생성      
        tx_inputs = []
        signing_wallets = [] 
        
        # Inputs 구성
        for item in selected_items:
            owner = item["pubKHash"]
            utxo = item["utxo"]
            wallet = self.wallet_map[owner]
            
            tx_inputs.append({
                "txid_referred": utxo.txid,
                "output_index": utxo.index,
                "pubK": wallet.get_pubK_hex(),
                "sig": ""
            })
            signing_wallets.append(wallet)

        # Outputs 구성
        tx_outputs = []
        for i in range(num_receivers):
            tx_outputs.append({
                "assetID": selected_asset_id,       
                "pubKHash": receivers[i].get_pubKHash(),
                "portion": portions[i]
            })

        # 트랜잭션 객체 생성
        tx = Transaction(inputs=tx_inputs, outputs=tx_outputs)
        
        # 서명 (각 Input의 주인이 직접 서명) 
        for i, wallet in enumerate(signing_wallets):
            tx.sign_input(i, wallet)
               
        return tx

    # 지분율 배정
    def split_portion_randomly(self, total, n):
        # 1명인 경우 총합 전체
        if n == 1: 
            return [total]
        
        # 여러명인 경우 지분 분배
        dividers = sorted(random.sample(range(1, total), n - 1))

        dividers = [0] + dividers + [total]
        portions = []
        for i in range(n):
            portions.append(dividers[i + 1] - dividers[i])
        return portions

    def send_transaction(self):
        target_node = self.fetch_utxos()    # UTXO 동기화 및 타겟 노드 확정
        
        # 동기화 실패하면 이번 턴은 쉼
        if not target_node:
            return

        # 트랜잭션 생성 
        tx = self.create_random_transaction()
        if not tx:  # 생성 실패는 지분이 없거나, 받을 사람이 없는 경우 등
            return
        tx_data = tx.to_dict()

        # 20% 확률로 유효하지 않은 트랜잭션으로 변조
        if random.random() < 0.2:
            error_type = random.randint(0, 3)
            if error_type == 0:     # 지분율 조작 (Input보다 Output이 더 큼)
                tx_data['outputs'][0]['portion'] += 99999
                print(f"[{self.user_id}] [TEST] 지분율 조작된 트랜잭션 생성.")

            elif error_type == 1:   # 서명 훼손
                if tx_data['inputs']:
                    tx_data['inputs'][0]['sig'] = "deadmeat" * 8    # 가짜 서명
                    print(f"[{self.user_id}] [TEST] 서명 훼손된 트랜잭션 생성.")

            elif error_type == 2:   # 공개키 불일치
                if tx_data['inputs']:
                    fake_wallet = Wallet()
                    tx_data['inputs'][0]['pubK'] = fake_wallet.get_pubK_hex()
                    print(f"[{self.user_id}] [TEST] 공개키 조작된 트랜잭션 생성.")

            else:                   # 자산 혼합 또는 불일치
                current_asset = tx_data['outputs'][0]['assetID']    # 현재 트랜잭션이 다루는 자산 ID
                
                # 다른 자산(UTXO)을 섞음
                other_utxo = None
                other_wallet = None
                
                # current_asset과 다른 자산이 있는지 찾음
                for pkh, utxos in self.utxo_pool.items():
                    for u in utxos:
                        if u.assetID != current_asset:
                            other_utxo = u
                            other_wallet = self.wallet_map[pkh]
                            break
                    if other_utxo: break
                
                if other_utxo:
                    # 다른 자산의 UTXO를 Input에 강제 추가
                    mixed_input = {
                        "txid_referred": other_utxo.txid,
                        "output_index": other_utxo.index,
                        "pubK": other_wallet.get_pubK_hex(),
                        "sig": "dummy_sig" # 서명은 틀려도 됨 (자산 섞임이 먼저 체크되길 기대)
                    }
                    tx_data['inputs'].append(mixed_input)   
                    tx_data['outputs'][0]['portion'] += other_utxo.portion  # 합계 검증에서 먼저 탈락하지 않도록 Output 양도 늘려줌
                    
                else:
                    # 다른 자산이 없으면 Output 자산 ID만 변경 (Input != Output)
                    tx_data['outputs'][0]['assetID'] = "Asset-Error-Mixed"
                print(f"[{self.user_id}] [TEST] 자산 ID 조작된 트랜잭션 생성")

        # 전송
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(1)
            s.connect(('127.0.0.1', target_node)) 
            
            msg = {
                'type': 'transaction',
                'sender': self.user_id,
                'content': tx_data
            }
            s.sendall(json.dumps(msg).encode('utf-8'))
            s.close()
            print(f"[{self.user_id}] 트랜잭션 전송 완료 ({tx.txid[:6]}...) -> F{target_node - 5000}")
        except:
            pass

# main 코드
if __name__ == "__main__":
    user = UserProcess()
    # print(f"[{user.user_id}] Process Started. Press Ctrl+C to stop.")
    user.send_transaction()
    try:
        while True:
            user.send_transaction()
            time.sleep(random.uniform(3, 5))
            
    except KeyboardInterrupt:
        print("\nProcess Stopped.")