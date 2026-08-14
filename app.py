import os
import sys
import streamlit as st
from dotenv import load_dotenv

# Setup python path to import our modules
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "discovery")))

load_dotenv()
WORKSPACE_ID = os.environ.get("FABRIC_WORKSPACE_ID")

from lakehouse_manager import list_lakehouses, create_lakehouse
from onelake_reader import list_schemas_and_tables, get_table_schema, get_table_preview

st.set_page_config(layout="wide", page_title="AI Pipeline Builder — Fabric")
st.title("AI Pipeline Builder — Fabric")

if not WORKSPACE_ID:
    st.error("FABRIC_WORKSPACE_ID not set in environment.")
    st.stop()

@st.cache_data(ttl=60)
def cached_list_lakehouses():
    return list_lakehouses(WORKSPACE_ID)

@st.cache_data(ttl=60)
def cached_list_tables(lakehouse_id: str):
    return list_schemas_and_tables(WORKSPACE_ID, lakehouse_id)

lakehouses = []
try:
    lakehouses = cached_list_lakehouses()
except Exception as e:
    st.error(f"Failed to load lakehouses: {e}")

col1, col2 = st.columns(2)

with col1:
    st.header("Source")
    lh_names = [lh["name"] for lh in lakehouses]
    selected_source_lh_name = st.selectbox("Source Lakehouse", options=lh_names, index=None, key="src_lh")
    
    if selected_source_lh_name:
        src_lh_id = next(lh["id"] for lh in lakehouses if lh["name"] == selected_source_lh_name)
        
        tables = []
        try:
            tables = cached_list_tables(src_lh_id)
        except Exception as e:
            st.error(f"Failed to load tables: {e}")
            
        table_options = []
        for t in tables:
            if t.get("schema_name"):
                table_options.append(f"{t['schema_name']}.{t['table_name']}")
            else:
                table_options.append(t["table_name"])
                
        selected_table = st.selectbox("Source Table", options=table_options, index=None, key="src_tbl")
        
        if selected_table:
            # Parse schema and table
            if "." in selected_table:
                schema_name, table_name = selected_table.split(".", 1)
            else:
                schema_name, table_name = None, selected_table
                
            try:
                schema = get_table_schema(WORKSPACE_ID, src_lh_id, table_name, schema_name)
                with st.expander("Schema"):
                    st.json(schema)
                    
                preview = get_table_preview(WORKSPACE_ID, src_lh_id, table_name, schema_name, n=20)
                st.dataframe(preview, use_container_width=True)
            except Exception as e:
                st.error(f"Failed to read table data: {e}")

with col2:
    st.header("Sink")
    sink_options = ["+ Create New Lakehouse"] + lh_names
    selected_sink_lh_name = st.selectbox("Sink Lakehouse", options=sink_options, index=None, key="snk_lh")
    
    if selected_sink_lh_name == "+ Create New Lakehouse":
        new_lh_name = st.text_input("New Lakehouse Name")
        if st.button("Create"):
            with st.spinner("Creating Lakehouse..."):
                try:
                    create_lakehouse(WORKSPACE_ID, new_lh_name)
                    st.success(f"Lakehouse '{new_lh_name}' created!")
                    # Clear cache to fetch new lakehouse
                    cached_list_lakehouses.clear()
                    st.session_state["snk_lh"] = new_lh_name
                    st.rerun()
                except Exception as e:
                    st.error(f"Failed to create lakehouse: {e}")
    elif selected_sink_lh_name:
        # Chosen an existing lakehouse
        target_table = st.text_input("Target Sink Table Name (e.g. clean_customers)", key="snk_tbl")

st.divider()

transformations = st.text_area("Transformations (describe in plain English)", key="transformations", height=150)
st.caption("Note: This connects to plan_generator.py in a later step.")

st.button("Generate Pipeline", disabled=True, help="Coming in the next step")
