
from sqlalchemy import Column, String, Float, DateTime, Boolean, ForeignKey, Integer, JSON, Text
from sqlalchemy.orm import relationship
from datetime import datetime
from uuid import uuid4
from infrastructure.database.base import Base

# ==========================================
# 5. NEURAL CORE & FEATURE STORE (New)
# ==========================================

class TransactionCluster(Base):
    """
    Represents a grouped 'Economic Event' that contains multiple conflicting signals.
    This is what the Neural Engine reasons about.
    """
    __tablename__ = "transaction_clusters"
    
    cluster_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    
    # Status of the Truth
    status = Column(String, default="PENDING") # PENDING, INFERRED, HUMAN_REVIEW, FINAL
    
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class FeatureStore(Base):
    """
    Stores engineered features for audit and replay.
    Supports GNN + Transformer Hybrid Inputs.
    """
    __tablename__ = "feature_store"
    
    feature_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    cluster_id = Column(String, ForeignKey("transaction_clusters.cluster_id"), index=True)
    
    # Feature Groups (JSON for flexibility, but could be columns for performance)
    atomic_features = Column(JSON)      # Amount stats, fee signals
    reliability_features = Column(JSON) # Trust scores
    contractual_features = Column(JSON) # Rules context
    temporal_features = Column(JSON)    # Sequence data
    behavioral_features = Column(JSON)  # Pattern anomaly
    
    model_version = Column(String) # e.g. "hybrid_v1"
    computed_at = Column(DateTime, default=datetime.utcnow)

class InferenceResult(Base):
    """
    The Output of the Neural Engine.
    Must be versioned and explainable.
    """
    __tablename__ = "inference_results"
    
    inference_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    cluster_id = Column(String, ForeignKey("transaction_clusters.cluster_id"), index=True)
    
    # The Verdict
    inferred_gross_amount = Column(Float)
    inferred_net_amount = Column(Float)
    inferred_state = Column(String) # SETTLED, REVERSED, DISPUTED
    
    # Confidence (The Control Plane)
    confidence_score = Column(Float) # 0.0 - 1.0
    confidence_band = Column(String) # AUTO_ACCEPT, FLAG_REVIEW
    
    # Explainability
    explanation = Column(Text)
    contributing_factors = Column(JSON) # {"amt_std": -0.5, "trust": 0.8}
    
    model_version = Column(String)
    created_at = Column(DateTime, default=datetime.utcnow)

# Linking Signals to Clusters
# We need to link CanonicalTransaction to Cluster
# Since we can't easily modify CanonicalTransaction in this step without migration involved,
# we'll assume a relationship or lookup table.
# For now, let's add a linkage table.

class ClusterSignalLink(Base):
    __tablename__ = "cluster_signal_links"
    
    link_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    cluster_id = Column(String, ForeignKey("transaction_clusters.cluster_id"))
    trace_id = Column(String, ForeignKey("canonical_transactions.trace_id"))
    
    link_type = Column(String, default="CANDIDATE") # CANDIDATE, CONFIRMED
    confidence = Column(Float, default=1.0)
