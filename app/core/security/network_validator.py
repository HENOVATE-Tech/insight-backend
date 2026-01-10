import socket
import ipaddress
from urllib.parse import urlparse

class NetworkSecurity:
    """
    Security utilities for network operations.
    Prevents SSRF by validating hostnames and IPs.
    """
    
    BLOCKED_RANGES = [
        ipaddress.ip_network("127.0.0.0/8"),
        ipaddress.ip_network("10.0.0.0/8"),
        ipaddress.ip_network("172.16.0.0/12"),
        ipaddress.ip_network("192.168.0.0/16"),
        ipaddress.ip_network("0.0.0.0/8"),
        ipaddress.ip_network("169.254.0.0/16"),
        ipaddress.ip_network("::1/128"),
        ipaddress.ip_network("fc00::/7"),
    ]

    @staticmethod
    def is_safe_host(hostname_or_url: str) -> bool:
        """
        Validates that a hostname or URL does not resolve to a private/local IP.
        """
        try:
            # Handle URL vs Hostname
            if "://" in hostname_or_url:
                hostname = urlparse(hostname_or_url).hostname
            else:
                hostname = hostname_or_url.split(":")[0] # Remove port if present

            if not hostname:
                return False

            # Resolve to IP
            try:
                ip_str = socket.gethostbyname(hostname)
            except socket.gaierror:
                # Could not resolve, might be effectively safe or invalid. 
                # If we can't resolve it, we can't connect, so it's "safe" in that sense?
                # But safer to fail open? No, fail closed.
                return False 

            ip = ipaddress.ip_address(ip_str)
            
            # Check against blocked ranges
            for blocked in NetworkSecurity.BLOCKED_RANGES:
                if ip in blocked:
                    return False
            
            return True

        except Exception as e:
            print(f"Security Check Failed: {e}")
            return False
