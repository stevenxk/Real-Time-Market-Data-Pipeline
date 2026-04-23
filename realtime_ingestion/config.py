"""Configuration loader."""

import os
import json
from dotenv import load_dotenv


class Config:
    """Load configuration from environment and watchlist."""

    def __init__(self):
        # Load .env from parent directory (PRJ root)
        parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        env_path = os.path.join(parent_dir, ".env")
        if os.path.exists(env_path):
            load_dotenv(env_path)
        
        # Finnhub API (trade-side key — separate from news-side to share rate limit)
        self.finnhub_api_key = os.getenv("FINNHUB_API_KEY_TRADE")
        if not self.finnhub_api_key:
            raise ValueError("FINNHUB_API_KEY_TRADE not set")
        self.finnhub_ws_url = "wss://ws.finnhub.io"
        
        # MongoDB
        self.mongodb_uri = os.getenv("MONGODB_URI")
        self.mongodb_db = os.getenv("MONGODB_DB", "trading_data")
        self.mongodb_collection = os.getenv("MONGODB_COLLECTION", "trades")
        
        if not self.mongodb_uri:
            raise ValueError("MONGODB_URI not set")
        
        # Load symbols from watchlist.json
        self.symbols = []
        self._load_watchlist()
    
    def _load_watchlist(self):
        """Load symbols from watchlist json (at PRJ root or current dir for Docker)."""
        # Try current directory first (Docker mounts it here)
        if os.path.exists("watchlist.json"):
            watchlist_path = "watchlist.json"
        else:
            # Fall back to parent directory (local development)
            parent_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            watchlist_path = os.path.join(parent_dir, "watchlist.json")
        
        if not os.path.exists(watchlist_path):
            raise FileNotFoundError(f"watchlist.json not found at {watchlist_path}")
        
        with open(watchlist_path, 'r') as f:
            watchlist_data = json.load(f)
        
        self.symbols = watchlist_data.get("symbols", [])
        
        if not self.symbols:
            raise ValueError("No symbols in watchlist")
    
    def get_websocket_url(self):
        """Get WebSocket URL with API token."""
        return f"{self.finnhub_ws_url}?token={self.finnhub_api_key}"
