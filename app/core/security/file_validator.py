from typing import IO
import binascii

class FileValidator:
    """
    Security Utility: Validates file content headers (Magic Numbers).
    Prevents extension spoofing (e.g. .exe renamed to .csv).
    """
    
    # Magic Numbers (Hex Signatures)
    SIGNATURES = {
        'pdf': b'%PDF',
        'xlsx': b'\x50\x4b\x03\x04', # PK..
        'xls': b'\xd0\xcf\x11\xe0',
        'png': b'\x89PNG\r\n\x1a\n',
        'jpg': b'\xff\xd8\xff',
        # CSV/JSON are text-based, so we check they usually start with printable chars
        # or specific chars like { [ or alphanumeric.
    }

    @staticmethod
    def validate_content_type(file_obj: IO, expected_type: str) -> bool:
        """
        Reads the first few bytes to verify the file signature matches the expected type.
        Resets file pointer after reading.
        """
        try:
            current_pos = file_obj.tell()
            file_obj.seek(0)
            
            # 1. Binary Formats
            if expected_type in ['pdf', 'xlsx', 'xls', 'png', 'jpg']:
                sig = FileValidator.SIGNATURES.get(expected_type)
                if not sig: return True # Unknown type, fallback to extension check? Or fail closed?
                
                header = file_obj.read(len(sig))
                file_obj.seek(current_pos)
                
                if not header.startswith(sig):
                     return False
                return True

            # 2. Text Formats (CSV, JSON)
            # Harder to validate strictly, but we can check for non-printable chars (binary data)
            # indicating a binary file (malware) trying to pass as text.
            header = file_obj.read(1024)
            file_obj.seek(current_pos)
            
            if expected_type in ['csv', 'json']:
                # Check for null bytes which usually indicate binary
                if b'\x00' in header:
                    return False
                    
            return True

        except Exception as e:
            print(f"File Validation Error: {e}")
            return False
