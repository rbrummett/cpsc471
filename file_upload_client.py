import socket
import os
import sys
import json
import hashlib
from pathlib import Path


class FileUploadClient:
    """
    Client socket for uploading files to a server.
    Supports chunked transfer and progress tracking.
    """
    
    def __init__(self, host='localhost', port=8080, chunk_size=4096):
        """
        Initialize file upload client.
        
        Args:
            host (str): Server hostname or IP
            port (int): Server port
            chunk_size (int): Size of chunks for file transfer (bytes)
        """
        self.host = host
        self.port = port
        self.chunk_size = chunk_size
        self.socket = None
        self.connected = False
    
    def connect(self):
        """Connect to the server."""
        try:
            self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.socket.settimeout(30)
            
            print(f"Connecting to {self.host}:{self.port}...")
            self.socket.connect((self.host, self.port))
            self.connected = True
            print(f"✓ Connected to {self.host}:{self.port}")
            return True
            
        except ConnectionRefusedError:
            print(f"✗ Connection refused by {self.host}:{self.port}")
            print("  Make sure the file upload server is running.")
            return False
        except socket.timeout:
            print(f"✗ Connection timeout")
            return False
        except Exception as e:
            print(f"✗ Connection error: {e}")
            return False
    
    def send_json(self, data):
        """Send JSON data with length prefix."""
        json_data = json.dumps(data).encode('utf-8')
        # Send length as 4-byte integer
        length = len(json_data)
        self.socket.sendall(length.to_bytes(4, 'big'))
        self.socket.sendall(json_data)
    
    def receive_json(self):
        """Receive JSON data with length prefix."""
        # Receive length (4 bytes)
        length_bytes = self._receive_exact(4)
        if not length_bytes:
            return None
        
        length = int.from_bytes(length_bytes, 'big')
        
        # Receive JSON data
        json_bytes = self._receive_exact(length)
        if not json_bytes:
            return None
        
        return json.loads(json_bytes.decode('utf-8'))
    
    def _receive_exact(self, num_bytes):
        """Receive exact number of bytes."""
        data = b''
        while len(data) < num_bytes:
            chunk = self.socket.recv(num_bytes - len(data))
            if not chunk:
                return None
            data += chunk
        return data
    
    def calculate_checksum(self, filepath):
        """Calculate MD5 checksum of file."""
        md5 = hashlib.md5()
        with open(filepath, 'rb') as f:
            while chunk := f.read(8192):
                md5.update(chunk)
        return md5.hexdigest()
    
    def upload_file(self, filepath, remote_filename=None):
        """
        Upload a file to the server.
        
        Args:
            filepath (str): Path to local file
            remote_filename (str): Name to save as on server (optional)
            
        Returns:
            bool: True if upload successful, False otherwise
        """
        if not self.connected:
            print("✗ Not connected to server")
            return False
        
        # Check if file exists
        if not os.path.isfile(filepath):
            print(f"✗ File not found: {filepath}")
            return False
        
        # Get file info
        file_size = os.path.getsize(filepath)
        filename = remote_filename or os.path.basename(filepath)
        
        print(f"\n{'='*60}")
        print(f"Uploading: {filepath}")
        print(f"Remote name: {filename}")
        print(f"Size: {self._format_size(file_size)}")
        print(f"{'='*60}")
        
        try:
            # Calculate checksum
            print("Calculating checksum...")
            checksum = self.calculate_checksum(filepath)
            print(f"Checksum: {checksum}")
            
            # Send file metadata
            metadata = {
                'type': 'upload',
                'filename': filename,
                'size': file_size,
                'checksum': checksum
            }
            
            print("\nSending file metadata...")
            self.send_json(metadata)
            
            # Wait for server acknowledgment
            response = self.receive_json()
            if not response or response.get('status') != 'ready':
                print(f"✗ Server not ready: {response}")
                return False
            
            print("✓ Server ready to receive file")
            
            # Send file in chunks
            print(f"\nTransferring file...")
            bytes_sent = 0
            
            with open(filepath, 'rb') as f:
                while True:
                    chunk = f.read(self.chunk_size)
                    if not chunk:
                        break
                    
                    self.socket.sendall(chunk)
                    bytes_sent += len(chunk)
                    
                    # Show progress
                    progress = (bytes_sent / file_size) * 100
                    self._show_progress(bytes_sent, file_size, progress)
            
            print("\n\nWaiting for server confirmation...")
            
            # Receive upload confirmation
            confirmation = self.receive_json()
            
            if not confirmation:
                print("✗ No response from server")
                return False
            
            if confirmation.get('status') == 'success':
                print(f"✓ Upload successful!")
                print(f"  Server checksum: {confirmation.get('checksum')}")
                
                if confirmation.get('checksum') == checksum:
                    print(f"  ✓ Checksum verified - file integrity confirmed")
                else:
                    print(f"  ⚠ Checksum mismatch - file may be corrupted")
                
                return True
            else:
                print(f"✗ Upload failed: {confirmation.get('message')}")
                return False
        
        except Exception as e:
            print(f"\n✗ Upload error: {e}")
            return False
    
    def upload_multiple_files(self, filepaths):
        """
        Upload multiple files.
        
        Args:
            filepaths (list): List of file paths to upload
            
        Returns:
            dict: Results with success/failure counts
        """
        results = {'success': 0, 'failed': 0, 'files': []}
        
        print(f"\nUploading {len(filepaths)} files...")
        
        for i, filepath in enumerate(filepaths, 1):
            print(f"\n[{i}/{len(filepaths)}]")
            
            success = self.upload_file(filepath)
            
            if success:
                results['success'] += 1
                results['files'].append({'path': filepath, 'status': 'success'})
            else:
                results['failed'] += 1
                results['files'].append({'path': filepath, 'status': 'failed'})
        
        print(f"\n{'='*60}")
        print(f"Upload Summary:")
        print(f"  Successful: {results['success']}")
        print(f"  Failed: {results['failed']}")
        print(f"{'='*60}")
        
        return results
    
    def list_server_files(self):
        """Request list of files on server."""
        if not self.connected:
            print("✗ Not connected to server")
            return None
        
        try:
            # Send list request
            request = {'type': 'list'}
            self.send_json(request)
            
            # Receive file list
            response = self.receive_json()
            
            if response and response.get('status') == 'success':
                files = response.get('files', [])
                
                if not files:
                    print("Server has no files")
                    return []
                
                print(f"\nServer Files ({len(files)}):")
                print(f"{'='*60}")
                
                for f in files:
                    size = self._format_size(f.get('size', 0))
                    print(f"  {f.get('name'):<40} {size:>15}")
                
                print(f"{'='*60}")
                return files
            else:
                print(f"✗ Failed to list files: {response}")
                return None
        
        except Exception as e:
            print(f"✗ Error listing files: {e}")
            return None
    
    def delete_server_file(self, filename):
        """Delete a file from the server."""
        if not self.connected:
            print("✗ Not connected to server")
            return False
        
        try:
            # Send delete request
            request = {
                'type': 'delete',
                'filename': filename
            }
            self.send_json(request)
            
            # Receive confirmation
            response = self.receive_json()
            
            if response and response.get('status') == 'success':
                print(f"✓ File deleted: {filename}")
                return True
            else:
                print(f"✗ Delete failed: {response.get('message')}")
                return False
        
        except Exception as e:
            print(f"✗ Delete error: {e}")
            return False
    
    def _show_progress(self, bytes_sent, total_bytes, progress):
        """Display upload progress bar."""
        bar_length = 40
        filled = int(bar_length * progress / 100)
        bar = '█' * filled + '░' * (bar_length - filled)
        
        size_sent = self._format_size(bytes_sent)
        size_total = self._format_size(total_bytes)
        
        print(f"\r[{bar}] {progress:.1f}% ({size_sent}/{size_total})", end='', flush=True)
    
    def _format_size(self, bytes_size):
        """Format bytes as human-readable size."""
        for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
            if bytes_size < 1024.0:
                return f"{bytes_size:.2f} {unit}"
            bytes_size /= 1024.0
        return f"{bytes_size:.2f} PB"
    
    def close(self):
        """Close the connection."""
        if self.socket:
            try:
                # Send disconnect message
                if self.connected:
                    disconnect_msg = {'type': 'disconnect'}
                    self.send_json(disconnect_msg)
                
                self.socket.close()
                print("\nConnection closed")
            except:
                pass
            finally:
                self.connected = False
                self.socket = None
    
    def __enter__(self):
        """Context manager entry."""
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        self.close()


def interactive_mode():
    """Interactive file upload client."""
    print("="*60)
    print("FILE UPLOAD CLIENT - INTERACTIVE MODE")
    print("="*60)
    
    # Get server details
    host = input("\nEnter server hostname (default: localhost): ").strip() or "localhost"
    port_input = input("Enter server port (default: 8080): ").strip()
    port = int(port_input) if port_input else 8080
    
    # Create client and connect
    client = FileUploadClient(host, port)
    
    if not client.connect():
        return
    
    print("\nCommands:")
    print("  upload <filepath>              - Upload a file")
    print("  multi <file1> <file2> ...      - Upload multiple files")
    print("  list                           - List files on server")
    print("  delete <filename>              - Delete file from server")
    print("  quit                           - Exit")
    print("="*60 + "\n")
    
    try:
        while client.connected:
            cmd = input("\nUpload> ").strip().split()
            
            if not cmd:
                continue
            
            command = cmd[0].lower()
            
            if command == 'quit':
                break
            
            elif command == 'upload':
                if len(cmd) < 2:
                    print("Usage: upload <filepath>")
                    continue
                
                filepath = ' '.join(cmd[1:])
                client.upload_file(filepath)
            
            elif command == 'multi':
                if len(cmd) < 2:
                    print("Usage: multi <file1> <file2> ...")
                    continue
                
                filepaths = cmd[1:]
                client.upload_multiple_files(filepaths)
            
            elif command == 'list':
                client.list_server_files()
            
            elif command == 'delete':
                if len(cmd) < 2:
                    print("Usage: delete <filename>")
                    continue
                
                filename = cmd[1]
                client.delete_server_file(filename)
            
            else:
                print(f"Unknown command: {command}")
    
    except KeyboardInterrupt:
        print("\n\nInterrupted by user")
    finally:
        client.close()


def example_single_upload():
    """Example: Upload a single file."""
    print("\n[EXAMPLE] Single File Upload")
    print("-"*60)
    
    with FileUploadClient('localhost', 8080) as client:
        if client.connected:
            # Upload a file
            client.upload_file('test.txt')


def example_multiple_uploads():
    """Example: Upload multiple files."""
    print("\n[EXAMPLE] Multiple File Upload")
    print("-"*60)
    
    with FileUploadClient('localhost', 8080) as client:
        if client.connected:
            files = ['file1.txt', 'file2.txt', 'file3.txt']
            client.upload_multiple_files(files)


def example_with_remote_name():
    """Example: Upload with custom remote filename."""
    print("\n[EXAMPLE] Upload with Custom Name")
    print("-"*60)
    
    with FileUploadClient('localhost', 8080) as client:
        if client.connected:
            client.upload_file('local_file.txt', remote_filename='server_file.txt')


if __name__ == "__main__":
    if len(sys.argv) > 1:
        if sys.argv[1] == "examples":
            print("Running examples...\n")
            example_single_upload()
            example_multiple_uploads()
            example_with_remote_name()
        elif sys.argv[1] == "upload" and len(sys.argv) > 2:
            # Quick upload mode
            host = 'localhost'
            port = 8080
            filepath = sys.argv[2]
            
            with FileUploadClient(host, port) as client:
                if client.connected:
                    client.upload_file(filepath)
        else:
            print("Usage:")
            print("  python file_upload_client.py              - Interactive mode")
            print("  python file_upload_client.py upload FILE  - Quick upload")
            print("  python file_upload_client.py examples     - Run examples")
    else:
        # Default: interactive mode
        interactive_mode()