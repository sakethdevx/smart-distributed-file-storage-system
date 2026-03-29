import sys
import os
import time

sys.path.append(os.path.dirname(os.path.abspath(__file__)))
from client.core import DistributedClient

def run_tests():
    print("--- Starting System Test ---")
    
    # 1. Initialize Clients (targeting the Live Render WS)
    c1 = DistributedClient("Client1", "storage/test_c1", 5001, "smart-distributed-file-storage-system.onrender.com", 10000)
    c2 = DistributedClient("Client2", "storage/test_c2", 5002, "smart-distributed-file-storage-system.onrender.com", 10000)
    
    # 2. Register with Central Server
    assert c1.register() == True
    assert c2.register() == True
    time.sleep(1)
    
    # 3. Upload a file
    c1.upload("test_upload.txt")
    time.sleep(2)
    
    # 4. Verify indexing
    c2.list_files()
    
    # 5. Download the file from Peer
    c2.download("test_upload.txt", "storage/downloads")
    time.sleep(1)
    
    downloaded_path = "storage/downloads/test_upload.txt"
    if os.path.exists(downloaded_path):
        with open(downloaded_path, "r") as f:
            content = f.read()
            print(f"Downloaded Content: {content.strip()}")
            if "Hello world" in content:
                print("SUCCESS: File verified!")
            else:
                print("FAILURE: File content mismatch.")
    else:
        print("FAILURE: File not downloaded.")

if __name__ == "__main__":
    run_tests()
