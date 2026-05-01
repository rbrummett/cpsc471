import socket
import os
import sys
import json
import hashlib
import threading
from datetime import datetime
from pathlib import Path


class FileUploadServer:
    """
    Server socket for receiving file uploads from clients.
    Supports multiple concurrent connections and file management.
    """
    
    def __init__(self, host='0.0.0.0', port=8080, upload_dir='uploads', max_clients=5):
        """
        Initialize file upload server.
        
        Args:
            host (str): Host address to bind to
            port (int): Port number to listen on
            upload_dir (str): Directory to save uploaded files
            max_clients (int): Maximum queued connections
        """
        self.host = host
        self.port = port
        self.upload_dir = upload_dir
        self.max_clients = max_clients
        self.socket = None
        self.running = False
        self.clients = []
        self.client_counter = 0
        self.lock = threading.Lock()
        
        # Create upload directory if it doesn't exist
        os.makedirs(self.upload_dir, exist_ok=True)
        print(f"Upload directory: {os.path.abspath(self.upload_dir)}")
    
    def start(self):
        """Start the server and begin listening."""
        try:
            # Create TCP socket
            self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            
            # Bind and listen
            self.socket.bind((self.host, self.port))
            self.socket.listen(self.max_clients)
            self.running = True
            
            print("="*70)
            print(f"FILE UPLOAD SERVER STARTED")
            print("="*70)
            print(f"Host: {self.host}")
            print(f"Port: {self.port}")
            print(f"Upload Directory: {os.path.abspath(self.upload_dir)}")
            print(f"Max Connections: {self.max_clients}")
            print("="*70)
            print("Waiting for connections...\n")
            
            return True
            
        except OSError as e:
            if e.errno == 48 or e.errno == 98:
                print(f"✗ Port {self.port} is already in use")
            else:
                print(f"✗ Error starting server: {e}")
            return False
        except Exception as e:
            print(f"✗ Error starting server: {e}")
            return False
    
    def accept_connections(self):
        """Main loop to accept client connections."""
        while self.running:
            try:
                client_socket, client_address = self.socket.accept()
                
                with self.lock:
                    self.client_counter += 1
                    client_id = self.client_counter
                
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                print(f"[{timestamp}] Client #{client_id} connected: {client_address[0]}:{client_address[1]}")
                
                # Handle client in separate thread
                client_thread = threading.Thread(
                    target=self.handle_client,
                    args=(client_socket, client_address, client_id),
                    daemon=True
                )
                client_thread.start()
                
                with self.lock:
                    self.clients.append({
                        'id': client_id,
                        'socket': client_socket,
                        'address': client_address,
                        'thread': client_thread
                    })
                
            except OSError:
                if self.running:
                    print("✗ Error accepting connection")
                break
            except Exception as e:
                print(f"✗ Error accepting connection: {e}")
                if not self.running:
                    break
    
    def handle_client(self, client_socket, client_address, client_id):
        """
        Handle communication with a single client.
        
        Args:
            client_socket: Client's socket object
            client_address: Client's address tuple
            client_id: Unique client identifier
        """
        print(f"[Client #{client_id}] Handler started")
        
        try:
            while self.running:
                # Receive request
                request = self.receive_json(client_socket)
                
                if not request:
                    break
                
                request_type = request.get('type')
                timestamp = datetime.now().strftime("%H:%M:%S")
                
                if request_type == 'upload':
                    print(f"[{timestamp}] Client #{client_id} uploading: {request.get('filename')}")
                    self.handle_upload(client_socket, client_id, request)
                
                elif request_type == 'list':
                    print(f"[{timestamp}] Client #{client_id} requested file list")
                    self.handle_list_files(client_socket, client_id)
                
                elif request_type == 'delete':
                    print(f"[{timestamp}] Client #{client_id} deleting: {request.get('filename')}")
                    self.handle_delete_file(client_socket, client_id, request)
                
                elif request_type == 'disconnect':
                    print(f"[{timestamp}] Client #{client_id} disconnecting")
                    break
                
                else:
                    print(f"[{timestamp}] Client #{client_id} unknown request: {request_type}")
                    self.send_json(client_socket, {
                        'status': 'error',
                        'message': f'Unknown request type: {request_type}'
                    })
        
        except ConnectionResetError:
            print(f"[Client #{client_id}] Connection reset")
        except Exception as e:
            print(f"[Client #{client_id}] Error: {e}")
        finally:
            try:
                client_socket.close()
            except:
                pass
            
            with self.lock:
                self.clients = [c for c in self.clients if c['id'] != client_id]
            
            print(f"[Client #{client_id}] Disconnected")
    
    def handle_upload(self, client_socket, client_id, metadata):
        """
        Handle file upload from client.
        
        Args:
            client_socket: Client's socket
            client_id: Client identifier
            metadata: File metadata (filename, size, checksum)
        """
        filename = metadata.get('filename')
        file_size = metadata.get('size')
        expected_checksum = metadata.get('checksum')
        
        if not filename or file_size is None:
            self.send_json(client_socket, {
                'status': 'error',
                'message': 'Invalid metadata'
            })
            return
        
        # Sanitize filename
        filename = os.path.basename(filename)
        filepath = os.path.join(self.upload_dir, filename)
        
        # Check for duplicate and rename if necessary
        if os.path.exists(filepath):
            base, ext = os.path.splitext(filename)
            counter = 1
            while os.path.exists(filepath):
                filename = f"{base}_{counter}{ext}"
                filepath = os.path.join(self.upload_dir, filename)
                counter += 1
            print(f"[Client #{client_id}] File exists, saving as: {filename}")
        
        try:
            # Send ready signal
            self.send_json(client_socket, {'status': 'ready'})
            
            # Receive file data
            print(f"[Client #{client_id}] Receiving {self._format_size(file_size)}...")
            
            bytes_received = 0
            md5 = hashlib.md5()
            
            with open(filepath, 'wb') as f:
                while bytes_received < file_size:
                    remaining = file_size - bytes_received
                    chunk_size = min(4096, remaining)
                    
                    chunk = client_socket.recv(chunk_size)
                    if not chunk:
                        raise Exception("Connection lost during transfer")
                    
                    f.write(chunk)
                    md5.update(chunk)
                    bytes_received += len(chunk)
                    
                    # Show progress
                    progress = (bytes_received / file_size) * 100
                    if bytes_received % (file_size // 10 + 1) == 0 or bytes_received == file_size:
                        print(f"[Client #{client_id}] Progress: {progress:.1f}% ({self._format_size(bytes_received)}/{self._format_size(file_size)})")
            
            # Verify checksum
            actual_checksum = md5.hexdigest()
            
            if actual_checksum == expected_checksum:
                print(f"[Client #{client_id}] ✓ Upload successful: {filename}")
                print(f"[Client #{client_id}]   Checksum verified: {actual_checksum}")
                
                self.send_json(client_socket, {
                    'status': 'success',
                    'filename': filename,
                    'checksum': actual_checksum,
                    'message': 'File uploaded successfully'
                })
            else:
                print(f"[Client #{client_id}] ⚠ Checksum mismatch!")
                print(f"[Client #{client_id}]   Expected: {expected_checksum}")
                print(f"[Client #{client_id}]   Actual: {actual_checksum}")
                
                self.send_json(client_socket, {
                    'status': 'warning',
                    'filename': filename,
                    'checksum': actual_checksum,
                    'message': 'File uploaded but checksum mismatch'
                })
        
        except Exception as e:
            print(f"[Client #{client_id}] ✗ Upload failed: {e}")
            
            # Clean up partial file
            if os.path.exists(filepath):
                try:
                    os.remove(filepath)
                except:
                    pass
            
            self.send_json(client_socket, {
                'status': 'error',
                'message': str(e)
            })
    
    def handle_list_files(self, client_socket, client_id):
        """Send list of uploaded files to client."""
        try:
            files = []
            
            for filename in os.listdir(self.upload_dir):
                filepath = os.path.join(self.upload_dir, filename)
                if os.path.isfile(filepath):
                    files.append({
                        'name': filename,
                        'size': os.path.getsize(filepath),
                        'modified': os.path.getmtime(filepath)
                    })
            
            self.send_json(client_socket, {
                'status': 'success',
                'files': files,
                'count': len(files)
            })
            
            print(f"[Client #{client_id}] Sent list of {len(files)} files")
        
        except Exception as e:
            print(f"[Client #{client_id}] Error listing files: {e}")
            self.send_json(client_socket, {
                'status': 'error',
                'message': str(e)
            })
    
    def handle_delete_file(self, client_socket, client_id, request):
        """Delete a file from the upload directory."""
        filename = request.get('filename')
        
        if not filename:
            self.send_json(client_socket, {
                'status': 'error',
                'message': 'No filename provided'
            })
            return
        
        # Sanitize filename
        filename = os.path.basename(filename)
        filepath = os.path.join(self.upload_dir, filename)
        
        try:
            if os.path.exists(filepath):
                os.remove(filepath)
                print(f"[Client #{client_id}] ✓ Deleted: {filename}")
                self.send_json(client_socket, {
                    'status': 'success',
                    'message': f'File deleted: {filename}'
                })
            else:
                print(f"[Client #{client_id}] File not found: {filename}")
                self.send_json(client_socket, {
                    'status': 'error',
                    'message': 'File not found'
                })
        
        except Exception as e:
            print(f"[Client #{client_id}] Error deleting file: {e}")
            self.send_json(client_socket, {
                'status': 'error',
                'message': str(e)
            })
    
    def send_json(self, client_socket, data):
        """Send JSON data with length prefix."""
        json_data = json.dumps(data).encode('utf-8')
        length = len(json_data)
        client_socket.sendall(length.to_bytes(4, 'big'))
        client_socket.sendall(json_data)
    
    def receive_json(self, client_socket):
        """Receive JSON data with length prefix."""
        try:
            # Receive length (4 bytes)
            length_bytes = self._receive_exact(client_socket, 4)
            if not length_bytes:
                return None
            
            length = int.from_bytes(length_bytes, 'big')
            
            # Receive JSON data
            json_bytes = self._receive_exact(client_socket, length)
            if not json_bytes:
                return None
            
            return json.loads(json_bytes.decode('utf-8'))
        
        except Exception as e:
            return None
    
    def _receive_exact(self, client_socket, num_bytes):
        """Receive exact number of bytes."""
        data = b''
        while len(data) < num_bytes:
            chunk = client_socket.recv(num_bytes - len(data))
            if not chunk:
                return None
            data += chunk
        return data
    
    def _format_size(self, bytes_size):
        """Format bytes as human-readable size."""
        for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
            if bytes_size < 1024.0:
                return f"{bytes_size:.2f} {unit}"
            bytes_size /= 1024.0
        return f"{bytes_size:.2f} PB"
    
    def get_server_stats(self):
        """Get current server statistics."""
        with self.lock:
            active_clients = len(self.clients)
        
        files = []
        total_size = 0
        
        for filename in os.listdir(self.upload_dir):
            filepath = os.path.join(self.upload_dir, filename)
            if os.path.isfile(filepath):
                size = os.path.getsize(filepath)
                files.append(filename)
                total_size += size
        
        return {
            'active_clients': active_clients,
            'total_files': len(files),
            'total_size': total_size,
            'upload_dir': os.path.abspath(self.upload_dir)
        }
    
    def print_stats(self):
        """Print server statistics."""
        stats = self.get_server_stats()
        
        print("\n" + "="*70)
        print("SERVER STATISTICS")
        print("="*70)
        print(f"Active Clients: {stats['active_clients']}")
        print(f"Total Files: {stats['total_files']}")
        print(f"Total Size: {self._format_size(stats['total_size'])}")
        print(f"Upload Directory: {stats['upload_dir']}")
        print("="*70 + "\n")
    
    def stop(self):
        """Stop the server and close all connections."""
        print("\nStopping server...")
        self.running = False
        
        # Close all client connections
        with self.lock:
            for client in self.clients:
                try:
                    client['socket'].close()
                except:
                    pass
        
        # Close server socket
        if self.socket:
            try:
                self.socket.close()
            except:
                pass
        
        print("Server stopped")
    
    def run(self):
        """Start and run the server (blocking)."""
        if not self.start():
            return
        
        try:
            self.accept_connections()
        except KeyboardInterrupt:
            print("\n\nServer interrupted by user")
        finally:
            self.stop()


def interactive_mode():
    """Run server with interactive commands."""
    print("="*70)
    print("FILE UPLOAD SERVER - INTERACTIVE MODE")
    print("="*70)
    
    # Get configuration
    port_input = input("\nEnter port number (default: 8080): ").strip()
    port = int(port_input) if port_input else 8080
    
    upload_dir = input("Enter upload directory (default: uploads): ").strip() or "uploads"
    
    # Create and start server
    server = FileUploadServer('0.0.0.0', port, upload_dir)
    
    # Start server in separate thread
    server_thread = threading.Thread(target=server.accept_connections, daemon=True)
    
    if server.start():
        server_thread.start()
        
        print("\nServer Commands:")
        print("  stats    - Show server statistics")
        print("  files    - List uploaded files")
        print("  stop     - Stop the server")
        print("="*70 + "\n")
        
        try:
            while server.running:
                cmd = input("Server> ").strip().lower()
                
                if cmd == 'stats':
                    server.print_stats()
                
                elif cmd == 'files':
                    files = os.listdir(server.upload_dir)
                    if not files:
                        print("No files uploaded yet")
                    else:
                        print(f"\nUploaded Files ({len(files)}):")
                        print("-"*70)
                        for f in files:
                            filepath = os.path.join(server.upload_dir, f)
                            size = os.path.getsize(filepath)
                            print(f"  {f:<50} {server._format_size(size):>15}")
                        print("-"*70)
                
                elif cmd == 'stop':
                    break
                
                elif cmd:
                    print(f"Unknown command: {cmd}")
        
        except KeyboardInterrupt:
            print("\n\nInterrupted")
        finally:
            server.stop()


if __name__ == "__main__":
    if len(sys.argv) > 1:
        if sys.argv[1] == "run":
            # Quick start mode
            port = int(sys.argv[2]) if len(sys.argv) > 2 else 8080
            upload_dir = sys.argv[3] if len(sys.argv) > 3 else "uploads"
            
            server = FileUploadServer('0.0.0.0', port, upload_dir)
            server.run()
        else:
            print("Usage:")
            print("  python file_upload_server.py              - Interactive mode")
            print("  python file_upload_server.py run [PORT] [DIR] - Quick start")
    else:
        # Default: interactive mode
        interactive_mode()