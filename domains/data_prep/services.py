from typing import List, Dict, Any
import re
import json

# In-Memory Persistence (Moved from api.py)
MOCK_RULES_DB: List[Dict] = [
    { "id": '1', "name": 'Standardize Nulls', "type": 'transformation', "active": True, "description": "Converts 'nan', 'null' to real nulls.", "logicType": 'python', "script": "if str(value).lower() in ['nan', 'null', 'n/a', 'undefined', '']: return None\nreturn value" },
    { "id": '2', "name": 'Trim Whitespace', "type": 'transformation', "active": True, "description": "Removes leading/trailing spaces.", "logicType": 'python', "script": "if isinstance(value, str): return value.strip()\nreturn value" },
    { "id": '3', "name": 'Fix Text Casing', "type": 'transformation', "active": True, "description": "Title Case for names.", "logicType": 'regex', "script": "s/(?:^|\\s)\\S/\\u$&/g" },
    { "id": '4', "name": 'Currency Normalization', "type": 'transformation', "active": False, "description": "Extracts amount.", "logicType": 'python', "script": "import re\nif isinstance(value, str): return float(re.sub(r'[^0-9.]', '', value))\nreturn value" },
    { "id": '5', "name": 'Email Validation', "type": 'validation', "active": False, "description": "Quarantines invalid email formats.", "logicType": 'python', "script": "import re\nif not re.match(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$', value):\n    return 'INVALID_EMAIL'\nreturn value" },
    { "id": '6', "name": 'Phone Normalization', "type": 'transformation', "active": False, "description": "Standardizes phone numbers to digits only.", "logicType": 'regex', "script": "s/[^0-9]//g" },
    { "id": '7', "name": 'Remove Special Chars', "type": 'transformation', "active": False, "description": "Removes non-alphanumeric characters.", "logicType": 'regex', "script": "s/[^a-zA-Z0-9\\s]//g" },
    { "id": '8', "name": 'Mask Credit Cards', "type": 'security', "active": True, "description": "Masks 16-digit card numbers.", "logicType": 'python', "script": "import re\nreturn re.sub(r'\\d{4}-\\d{4}-\\d{4}-(\\d{4})', '****-****-****-\\1', value)" },
]

class DataPrepService:
    @staticmethod
    def get_rules():
        return MOCK_RULES_DB

    @staticmethod
    def add_rule(rule: dict):
        MOCK_RULES_DB.append(rule)
        return rule

    @staticmethod
    def update_rule(rule_id: str, rule_data: dict):
        for i, r in enumerate(MOCK_RULES_DB):
            if r['id'] == rule_id:
                updated = {**r, **rule_data}
                MOCK_RULES_DB[i] = updated
                return updated
        return None

    @staticmethod
    def toggle_rule(rule_id: str):
        for r in MOCK_RULES_DB:
            if r['id'] == rule_id:
                r['active'] = not r['active']
                return r
        return None

    @staticmethod
    def apply_cleaning_rules(record: Dict[str, Any], custom_rules: List[Dict] = None) -> Dict[str, Any]:
        """
        Applies cleaning rules to the record in sequence.
        If custom_rules is provided (e.g. from Data Prep workspace), they are applied.
        Otherwise, default active MOCK_RULES_DB rules are used.
        """
        cleaned_record = record.copy()
        
        # Determine which rules to run
        if custom_rules:
            active_rules = custom_rules
        else:
            active_rules = [r for r in MOCK_RULES_DB if r['active']]
        
        # Iterate over every field in the record
        for key, value in cleaned_record.items():
            current_value = value
            
            # Apply each rule to the value
            for rule in active_rules:
                try:
                    if rule['logicType'] == 'python':
                        current_value = DataPrepService._apply_python_rule(current_value, rule['script'])
                    elif rule['logicType'] == 'regex':
                        current_value = DataPrepService._apply_regex_rule(current_value, rule['script'])
                except Exception as e:
                    # On error, we just keep the value as is (or log it)
                    # For production, we would want to log this failure
                    pass
            
            cleaned_record[key] = current_value
            
        return cleaned_record

    _script_cache: Dict[str, Any] = {}

    @staticmethod
    def _apply_python_rule(val, script):
        if script not in DataPrepService._script_cache:
            try:
                # Wrap script in a function to allow 'return'
                wrapped_script = f"def processor(value):\n" + "\n".join([f"    {line}" for line in script.split('\n')]) + "\nresult = processor(value)"
                DataPrepService._script_cache[script] = compile(wrapped_script, '<string>', 'exec')
            except Exception:
                return val
        
        compiled = DataPrepService._script_cache.get(script)
        if not compiled: return val
        
        local_scope = {"value": val, "re": re}
        try:
            exec(compiled, {}, local_scope)
            return local_scope.get('result', val)
        except Exception:
            return val

    @staticmethod
    def _apply_regex_rule(val, script):
        if not isinstance(val, str): return val
        # Parse sed-like syntax: s/regex/replacement/flags
        if script.startswith("s/"):
            parts = script.split('/')
            if len(parts) >= 3:
                pattern = parts[1]
                replacement = parts[2]
                return re.sub(pattern, replacement, val)
        return val
