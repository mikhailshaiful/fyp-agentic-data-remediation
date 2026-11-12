import os
import json
import pandas as pd
from pydantic import BaseModel, Field
from langchain_openai import ChatOpenAI
from langchain_core.prompts import ChatPromptTemplate
from dotenv import load_dotenv

load_dotenv()

# Define the constrained transformation library structure
class TransformationFunction(BaseModel):
    function_name: str = Field(
        description="Must be one of: 'strip-and-cast', 'regex-replace', 'type-coerce', 'null-impute', 'deduplicate', 'escalate'"
    )
    target_column: str = Field(description="The name of the column to apply the transformation to.")
    parameters: dict = Field(
        description="A dictionary of parameters required for the selected function (e.g., {'pattern': '[^0-9]', 'replacement': ''} for regex-replace, or {'target_type': 'int'} for type-coerce). Use {} for escalate."
    )
    reasoning: str = Field(description="Brief explanation of why this function was chosen based on the error trace.")

def setup_agent():
    # We use gpt-4o-mini as decided, using the Structured Outputs API (.with_structured_output)
    # This guarantees the LLM returns our exact Pydantic schema.
    llm = ChatOpenAI(model="gpt-4o-mini", temperature=0)
    structured_llm = llm.with_structured_output(TransformationFunction)
    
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

        Escalate when the correct value cannot be derived from the information in the record itself,
        for example a missing identifier. Never invent, guess or insert a placeholder (such as 'Unknown',
        0 or a made-up ID) for a missing identifier, because a placeholder passes validation but is wrong.
        An escalated record is not a failure; a fabricated value is.

        The error trace is a JSON object mapping each failing column to its problem.
        The key "_record" means the whole record is an exact duplicate of another
        record; only then is 'deduplicate' appropriate (use target_column "_record").

        You must NOT write freeform code. You must output the exact JSON parameters required to invoke one of these pre-built functions.
        """),
        ("human", "Row Data: {row_data}\n\nError Trace: {error_trace}")
    ])
    
    return prompt | structured_llm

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
