
from sqlalchemy import Column, String, Integer, Float, JSON, Boolean, DateTime, ForeignKey, Text
from datetime import datetime
from uuid import uuid4
from infrastructure.database.base import Base

class CleaningRuleSet(Base):
    __tablename__ = "cleaning_rule_sets"
    rule_set_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    tenant_id = Column(String, ForeignKey("tenants.tenant_id"), index=True)
    name = Column(String, nullable=False)
    
    version = Column(Integer, default=1)
    is_active = Column(Boolean, default=True)
    is_default = Column(Boolean, default=False)
    
    created_at = Column(DateTime, default=datetime.utcnow)

class CleaningRule(Base):
    __tablename__ = "cleaning_rules"
    rule_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    rule_set_id = Column(String, ForeignKey("cleaning_rule_sets.rule_set_id"), index=True)
    
    column_name = Column(String, nullable=False)
    operation = Column(String, nullable=False) # TRIM, UPPER, REGEX_REPLACE, TYPE_CAST, FILL_NULL
    parameters = Column(JSON, default={}) # {"regex": "...", "value": "..."}
    sequence_order = Column(Integer, default=0)
    
    is_active = Column(Boolean, default=True)
    
class CleaningCompilation(Base):
    """Compiled optimization details for a rule set"""
    __tablename__ = "cleaning_compilations"
    compilation_id = Column(String, primary_key=True, default=lambda: str(uuid4()))
    rule_set_id = Column(String, ForeignKey("cleaning_rule_sets.rule_set_id"))
    
    compiled_code_path = Column(String) # Path to generated Python/Rust artifact
    hash_signature = Column(String)
    
    created_at = Column(DateTime, default=datetime.utcnow)
