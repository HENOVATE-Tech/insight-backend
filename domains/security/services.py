import os
import io
# import magic  # Commenting out magic dependency to avoid installation issues if missing, using basic checks
from fastapi import UploadFile, HTTPException

class SecurityService:
    MAX_FILE_SIZE = 1024 * 1024 * 1024  # 1 GB limit
    ALLOWED_EXTENSIONS = {".csv", ".xls", ".xlsx", ".json"}
    
    @staticmethod
    async def validate_file(file: UploadFile) -> str:
        """
        Performs integrity checks.
        Returns "VERIFIED" if pass, raises HTTPException if fail.
        """
        # 1. Size Check
        file.file.seek(0, 2)
        size = file.file.tell()
        file.file.seek(0)
        
        if size > SecurityService.MAX_FILE_SIZE:
             raise HTTPException(status_code=400, detail=f"File too large. Limit is {SecurityService.MAX_FILE_SIZE/1024/1024}MB.")
        
        # 2. Extension Check (Basic) - Magic is better but requires libs
        filename = file.filename or ""
        ext = os.path.splitext(filename)[1].lower()
        if ext not in SecurityService.ALLOWED_EXTENSIONS:
             raise HTTPException(status_code=400, detail=f"Unsupported file extension: {ext}")

        # 3. Malware Scan (Stub)
        if not SecurityService._scan_malware(file):
             raise HTTPException(status_code=400, detail="Security Threat Detected (Malware Score High)")
        
        return "VERIFIED"

    @staticmethod
    def _scan_malware(file: UploadFile) -> bool:
        # Placeholder for Antivirus integration
        return True
