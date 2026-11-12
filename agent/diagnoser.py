import os
import json
import pandas as pd
from typing import List, Optional
from pydantic import BaseModel, Field
from langchain_openai import ChatOpenAI
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.runnables import RunnableLambda
from dotenv import load_dotenv

load_dotenv()

# Define the constrained transformation library structure.
# 12 Nov 2026: 'parameters' was a free-form dict. OpenAI's strict Structured Outputs
# rejects that (HTTP 400: every object needs a fixed shape with additionalProperties=false),
# so the parameters now have a typed schema. Unused fields are null. This also stops the
# model from inventing parameter names that no library function accepts.
class FunctionParameters(BaseModel):
    pattern: Optional[str] = Field(None, description="regex-replace only: the regular expression to match.")
    replacement: Optional[str] = Field(None, description="regex-replace only: the replacement text.")
    target_type: Optional[str] = Field(None, description="strip-and-cast / type-coerce only: 'int', 'float' or 'str'.")
    impute_value: Optional[str] = Field(None, description="null-impute only: the value to fill in.")
    subset_columns: Optional[List[str]] = Field(None, description="deduplicate only: the columns that define a duplicate.")


class TransformationFunction(BaseModel):
    function_name: str = Field(
        description="Must be one of: 'strip-and-cast', 'regex-replace', 'type-coerce', 'null-impute', 'deduplicate', 'escalate'"
    )
    target_column: str = Field(description="The name of the column to apply the transformation to.")
    parameters: FunctionParameters = Field(
        description="Fill only the fields the selected function needs and leave the others null (all null for escalate)."
    )
    reasoning: str = Field(description="Brief explanation of why this function was chosen based on the error trace.")


# Which parameters each library function accepts (sandbox/transformation_library.py).
ACCEPTED_PARAMETERS = {
    'strip-and-cast': ['target_type'],
    'regex-replace': ['pattern', 'replacement'],
    'type-coerce': ['target_type'],
    'null-impute': ['impute_value'],
    'deduplicate': ['subset_columns'],
    'escalate': [],
}


class AgentDecision(BaseModel):
    """The decision handed to the sandbox and audit log: parameters as a plain dict
    holding only the keys the chosen function accepts."""
    function_name: str
    target_column: str
    parameters: dict
    reasoning: str


def to_decision(result: TransformationFunction) -> AgentDecision:
    raw = result.parameters.model_dump()
    keys = ACCEPTED_PARAMETERS.get(result.function_name, [k for k, v in raw.items() if v is not None])
    params = {k: raw[k] for k in keys if raw.get(k) is not None}
    return AgentDecision(function_name=result.function_name, target_column=result.target_column,
                         parameters=params, reasoning=result.reasoning)


def setup_agent():
    # We use gpt-4o-mini as decided, using the Structured Outputs API (.with_structured_output)
    # This guarantees the LLM returns our exact Pydantic schema.
    llm = ChatOpenAI(model="gpt-4o-mini", temperature=0)
    structured_llm = llm.with_structured_output(TransformationFunction, method="json_schema", strict=True)
    
    prompt = ChatPromptTemplate.from_messages([
        ("system", """You are an autonomous data remediation agent.
        Your job is to read an error trace and a sample row of corrupted data, and select the appropriate remediation function from our constrained library.
        
        Available functions:
        - strip-and-cast: Removes whitespace and casts to a target type (params: 'target_type')
        - regex-replace: Replaces substring based on regex (params: 'pattern', 'replacement')
        - type-coerce: Coerces types, usually numeric (params: 'target_type')
        - null-impute: Fills missing values (params: 'impute_value')
        - deduplicate: Removes duplicate records (params: 'subset_columns')
        - escalate: Changes nothing and hands the record to a human data engineer (no params)

        Decide first whether the correct value can be recovered from the record itself
        (for example by removing stray text, whitespace or corrupted characters).
        If it can, choose the matching repair function.
        If it cannot (for example an identifier such as the Customer ID is missing), choose escalate.
        A missing identifier must always be escalated: any value you fill in would be invented,
        and an invented value passes validation while being wrong.
        Escalating is a correct outcome, not a failure.

        The error trace is a JSON object mapping each failing column to its problem.
        The key "_record" means the whole record is an exact duplicate of another
        record; only then is 'deduplicate' appropriate (use target_column "_record").

        You must NOT write freeform code. You must output the exact parameters required to invoke one of these pre-built functions; leave parameters the function does not use as null.
        """),
        ("human", "Row Data: {row_data}\n\nError Trace: {error_trace}")
    ])
    
    return prompt | structured_llm | RunnableLambda(to_decision)

def run_diagnoser():
    agent = setup_agent()
    
    quarantine_file = './data/quarantine/quarantined_batch.csv'
    if not os.path.exists(quarantine_file):
        quarantine_file = os.path.abspath(os.path.join(os.path.dirname(__file__), '../data/quarantine/quarantined_batch.csv'))
    if not os.path.exists(quarantine_file):
        print("No quarantine file found.")
        return
        
    df = pd.read_csv(quarantine_file)
    print(f"Loaded {len(df)} quarantined records for diagnosis.")
    
    # Process the first few records as a prototype
    for idx, row in df.head(3).iterrows():
        print(f"\n--- Analyzing Record {idx} ---")
        row_dict = row.to_dict()
        
        # Pop the error trace out so it's separate from the raw data payload
        error_trace = row_dict.pop('error_trace', 'No error trace provided')
        
        print(f"Fault: {error_trace}")
        
        try:
            # Invoke the agent
            result = agent.invoke({
                "row_data": json.dumps(row_dict),
                "error_trace": error_trace
            })
            
            print(f"Agent Decision: {result.function_name}")
            print(f"Target Column: {result.target_column}")
            print(f"Parameters: {result.parameters}")
            print(f"Reasoning: {result.reasoning}")
            
        except Exception as e:
            print(f"Agent failed to diagnose: {e}")

if __name__ == "__main__":
    run_diagnoser()
