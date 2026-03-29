import argparse
import os
import uuid
import sys

# Ensure shared modules can be imported
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from client.core import DistributedClient

def main():
    parser = argparse.ArgumentParser(description="Distributed CLI Client")
    parser.add_argument("--storage", type=str, default="storage/default", help="Directory for storing local chunks")
    parser.add_argument("--ip", type=str, default="smart-distributed-file-storage-system.onrender.com", help="Central Meta Hub")
    
    args = parser.parse_args()
    
    print(f"Initializing distributed P2P edge node...")
    
    # Instantiate the client (port and client_id are entirely automatically generated now!)
    client = DistributedClient(
        storage_dir=args.storage,
        server_ip=args.ip
    )
    
    print("\nSystem started. Type 'help' for available commands.")
    
    # Simple CLI loop
    while True:
        try:
            raw_input = input("\n[DFS] > ").strip()
            if not raw_input:
                continue
                
            parts = raw_input.split(maxsplit=1)
            cmd = parts[0].lower()
            arg = parts[1].strip("'\"") if len(parts) > 1 else ""
            
            if cmd == "register":
                client.register()
                
            elif cmd == "upload":
                if not arg:
                    print("Missing argument: Usage -> upload <file_path>")
                else:
                    client.upload(arg)
                    
            elif cmd == "download":
                if not arg:
                    print("Missing argument: Usage -> download <file_name>")
                else:
                    client.download(arg)
                    
            elif cmd == "delete":
                if not arg:
                    print("Missing argument: Usage -> delete <file_name>")
                else:
                    client.delete(arg)
                    
            elif cmd == "list_files":
                client.list_files()
                
            elif cmd == "status":
                client.status()
                
            elif cmd == "help":
                print("Available Commands:")
                print("  register           - Link this client node with the central metadata server (required before actions)")
                print("  upload <file>      - Publish a local file to the distributed network")
                print("  download <file>    - Fetch a distributed file and compile it securely in locally")
                print("  delete <file>      - Permanently revoke and destroy a file you uploaded")
                print("  list_files         - List all distributed files known to the central server")
                print("  status             - Show operational node diagnostics")
                print("  quit               - Disconnect gracefully")
                
            elif cmd in ["quit", "exit"]:
                print("Disconnecting node. Goodbye!")
                break
                
            else:
                print(f"Unknown command '{cmd}'. Type 'help' to review supported operations.")
                
        except (KeyboardInterrupt, EOFError):
            print("\nForce quitting terminal...")
            break
        except Exception as e:
            print(f"Error executing command: {e}")

if __name__ == "__main__":
    main()
