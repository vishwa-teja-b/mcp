from langgraph.graph import StateGraph , START, END
from langgraph.checkpoint.memory import InMemorySaver
from typing import TypedDict, Annotated
from langchain_openai import ChatOpenAI
import operator
from langchain_core.messages import BaseMessage , HumanMessage
from langgraph.checkpoint.mongodb import MongoDBSaver
from langsmith import traceable
from dotenv import load_dotenv
from langchain_community.tools import DuckDuckGoSearchRun
import requests
from langchain_community.tools import tool
from langgraph.prebuilt import ToolNode , tools_condition
from langchain_core.messages import AIMessage

from langchain_mcp_adapters.client import MultiServerMCPClient
import asyncio

load_dotenv()

# model_name = "openai/gpt-oss-120b:free"
model_name="arcee-ai/trinity-large-preview:free"

chat_llm = ChatOpenAI(
    model=model_name,
    base_url="https://openrouter.ai/api/v1",
    api_key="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"
)

import os

# DEFINE MCP CLIENT - FastMCP Cloud requires authentication
client = MultiServerMCPClient(  
    {
        "calculator-mcp-server": {
            "transport": "streamable_http",
            "url": "https://calculator-mcp-server.fastmcp.app/mcp",
            "headers": {
                "Authorization": f"Bearer {os.getenv('FASTMCP_API_KEY')}"
            }
        }
    }
)

# define schema

class ChatbotSchema(TypedDict):
    messages : Annotated[list[BaseMessage], operator.add]

async def main():

    tools = await client.get_tools()

    llm_with_tools = chat_llm.bind_tools(tools)
    
    chatbot_graph = StateGraph(ChatbotSchema)

    @traceable(name="chat-node") # nodes must be made async
    async def chat_node(state: ChatbotSchema):

        message = state["messages"]

        response = llm_with_tools.invoke(message)

        return {
            "messages" : [response]
        }

    tool_node = ToolNode(tools)  # ToolNode is async by default

    # define nodes and edges in the graph

    chatbot_graph.add_node("chat_node",chat_node)
    chatbot_graph.add_node("tools", tool_node)

    chatbot_graph.add_edge(START, "chat_node")
    chatbot_graph.add_conditional_edges("chat_node", tools_condition)
    chatbot_graph.add_edge("tools","chat_node")

    DB_URI = "mongodb+srv://vishwateja2k4_db_user:vishwa2672k4@cluster0.ha5lqh2.mongodb.net/"
    DB_NAME="basic-chatbot-langGraph"

    CHECKPOINT_COLLECTION_NAME = "chatbot"

    with MongoDBSaver.from_conn_string(conn_string=DB_URI, db_name=DB_NAME, checkpoint_collection_name=CHECKPOINT_COLLECTION_NAME) as checkpointer:
        chatbot = chatbot_graph.compile(checkpointer=checkpointer)
        print(chatbot)

        config = {"configurable" : {"thread_id" : "thread_3"}, "metadata" : {"thread_id" : "thread_3"}}

        query = "Which company owns Youtube and what is the price of 1 stock of that company (Owner/Parent of Youtube)?"
        initial_state = {
            'messages': [HumanMessage(content=f"{query}")]
        }

        # final_state = chatbot.invoke(initial_state,config)

        # LLM STREAMING
        
        streamed_tokens = chatbot.astream(initial_state,config,stream_mode="messages")   # for invoking use ainvoke

        async for message_chunk , metadata in streamed_tokens:

            if isinstance(message_chunk, AIMessage):
                # print(True)
                print(message_chunk.content, end="", flush=True)

if __name__=="__main__":
    asyncio.run(main())