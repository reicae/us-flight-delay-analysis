
import streamlit as st
import pandas as pd
import altair as alt
from pathlib import Path

# PAGE CONFIGURATION

st.set_page_config(
    page_title="Flight Delay Analytics",
    page_icon="✈️",
    layout="wide"
)

DATA = Path(__file__).resolve().parent / "data" / "final_flights"

MONTHS = [
    "Jan", "Feb", "Mar", "Apr",
    "May", "Jun", "Jul", "Aug",
    "Sep", "Oct", "Nov", "Dec"
]

CAUSES = {
    "DELAY_DUE_CARRIER": "Carrier",
    "DELAY_DUE_WEATHER": "Weather",
    "DELAY_DUE_NAS": "National Airspace System",
    "DELAY_DUE_SECURITY": "Security",
    "DELAY_DUE_LATE_AIRCRAFT": "Late Aircraft"
}

# LOAD AND SUMMARIZE FINAL PIPELINE DATA

@st.cache_data(show_spinner="Loading Spark pipeline data...")
def load_flights():

    columns = [
        "FL_DATE",
        "AIRLINE",
        "ORIGIN",
        "ORIGIN_CITY",
        "DEP_DELAY",
        "CANCELLED",
        "is_delayed",
        *CAUSES.keys()
    ]

    df = pd.read_parquet(DATA, columns=columns)

    df["FL_DATE"] = pd.to_datetime(df["FL_DATE"])

    df["Year"] = df["FL_DATE"].dt.year
    df["Month"] = df["FL_DATE"].dt.month

    df["Texas"] = df["ORIGIN_CITY"].str.endswith(
        ", TX", na=False
    )

    df["AIRLINE"] = df["AIRLINE"].fillna("Unknown")
    df["ORIGIN"] = df["ORIGIN"].fillna("Unknown")

    df["AIRLINE"] = df["AIRLINE"].astype("category")
    df["ORIGIN"] = df["ORIGIN"].astype("category")

    df["Delayed"] = df["is_delayed"].eq(1)

    df["Cancelled"] = df["CANCELLED"].eq(1)

    df["Weather_Flight"] = df[
        "DELAY_DUE_WEATHER"
    ].gt(0)

    # Exclude cancellations from average departure delay
    df["DEP_DELAY"] = df["DEP_DELAY"].where(
        df["CANCELLED"].eq(0)
    )

    # Summarize the data for faster dashboard filtering
    summary = df.groupby(
        ["Year", "Month", "Texas", "ORIGIN", "AIRLINE"],
        observed=True,
        dropna=False
    ).agg(
        Total_Flights=("ORIGIN", "size"),
        Delayed_Flights=("Delayed", "sum"),
        Cancelled_Flights=("Cancelled", "sum"),
        Delay_Sum=("DEP_DELAY", "sum"),
        Delay_Count=("DEP_DELAY", "count"),
        Weather_Flights=("Weather_Flight", "sum"),
        Carrier_Minutes=("DELAY_DUE_CARRIER", "sum"),
        Weather_Minutes=("DELAY_DUE_WEATHER", "sum"),
        NAS_Minutes=("DELAY_DUE_NAS", "sum"),
        Security_Minutes=("DELAY_DUE_SECURITY", "sum"),
        Late_Aircraft_Minutes=(
            "DELAY_DUE_LATE_AIRCRAFT", "sum"
        )
    ).reset_index()

    return summary


df = load_flights()

# DASHBOARD HEADER

st.title("✈️ Flight Delay Analytics Dashboard")

st.caption(
    "Big Data Analytics | Airport and Airline Performance"
)

st.success(
    "Connected to the final Apache Spark Parquet dataset."
)

st.caption(
    "Dataset coverage: January 2019 through August 2023."
)

# SIDEBAR FILTERS

st.sidebar.header("Dashboard Filters")

coverage = st.sidebar.radio(
    "Geographic Coverage",
    ["Texas Airports", "All Airports"]
)

filtered = df

if coverage == "Texas Airports":
    filtered = filtered[filtered["Texas"]]

years = sorted(filtered["Year"].dropna().unique())

selected_years = st.sidebar.multiselect(
    "Select Year(s)",
    options=years
)

if selected_years:
    filtered = filtered[
        filtered["Year"].isin(selected_years)
    ]

selected_months = st.sidebar.multiselect(
    "Select Month(s)",
    options=list(range(1, 13)),
    format_func=lambda m: MONTHS[m - 1]
)

if selected_months:
    filtered = filtered[
        filtered["Month"].isin(selected_months)
    ]

airport_options = sorted(
    filtered["ORIGIN"].unique().tolist()
)

selected_airports = st.sidebar.multiselect(
    "Select Airport(s)",
    options=airport_options
)

airline_options = sorted(
    filtered["AIRLINE"].unique().tolist()
)

selected_airlines = st.sidebar.multiselect(
    "Select Airline(s)",
    options=airline_options
)

if selected_airports:
    filtered = filtered[
        filtered["ORIGIN"].isin(selected_airports)
    ]

if selected_airlines:
    filtered = filtered[
        filtered["AIRLINE"].isin(selected_airlines)
    ]

st.sidebar.caption(
    "Leave selections empty to include all available values."
)

if filtered.empty:
    st.warning("No flights match the selected filters.")
    st.stop()

# DYNAMIC SUMMARY METRICS

total_flights = filtered["Total_Flights"].sum()
delayed_flights = filtered["Delayed_Flights"].sum()
cancelled_flights = filtered["Cancelled_Flights"].sum()

delay_count = filtered["Delay_Count"].sum()

avg_delay = (
    filtered["Delay_Sum"].sum() / delay_count
    if delay_count > 0 else None
)

delay_rate = delayed_flights / total_flights * 100
cancel_rate = cancelled_flights / total_flights * 100

st.subheader("Flight Analytics Summary")

col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "Flight Records",
    f"{total_flights:,}"
)

col2.metric(
    "Avg. Departure Delay",
    f"{avg_delay:.2f} min"
    if avg_delay is not None else "N/A"
)

col3.metric(
    "Delay Rate",
    f"{delay_rate:.2f}%"
)

col4.metric(
    "Cancellation Rate",
    f"{cancel_rate:.2f}%"
)

st.caption(
    "Delay rate uses the pipeline's is_delayed flag "
    "divided by the number of selected records."
)

st.divider()

# NAVIGATION TABS

overview, airports, airlines, seasonal, weather = st.tabs([
    "Overview",
    "Airport Traffic",
    "Airline Performance",
    "Seasonal Trends",
    "Weather & Delay Causes"
])

# OVERVIEW

with overview:

    st.header("Project Overview")

    st.write(
        "This project analyzes historical flight records "
        "to examine airport traffic, airline performance, "
        "seasonal delay patterns, and reported delay causes, "
        "with a primary focus on Texas airports."
    )

    st.subheader("Current Data Selection")

    st.write(f"Geographic coverage: {coverage}")
    st.write(f"Flight records: {total_flights:,}")

    st.write(
        f"Airports represented: "
        f"{filtered['ORIGIN'].nunique()}"
    )

    st.write(
        f"Airlines represented: "
        f"{filtered['AIRLINE'].nunique()}"
    )

    st.subheader("Project Workflow")

    st.code(
        "Raw Flight Data\n"
        "       ↓\n"
        "Apache Spark Pipeline\n"
        "       ↓\n"
        "Parquet Storage\n"
        "       ↓\n"
        "Pandas Data Import and Aggregation\n"
        "       ↓\n"
        "Interactive Streamlit Dashboard",
        language="text"
    )

    st.subheader("Technologies Used")

    st.write(
        "Apache Spark | Python | Pandas | PyArrow | "
        "Parquet | Altair | Streamlit | GitHub"
    )

# AIRPORT TRAFFIC

with airports:

    st.header("Airport Traffic Analysis")

    airport_summary = filtered.groupby(
        "ORIGIN", observed=True
    )["Total_Flights"].sum().reset_index()

    airport_summary = airport_summary.sort_values(
        "Total_Flights",
        ascending=False
    )

    top_airports = airport_summary.head(15)

    airport_chart = alt.Chart(
        top_airports
    ).mark_bar(
        cornerRadiusEnd=4,
        color="#4682B4"
    ).encode(
        x=alt.X(
            "Total_Flights:Q",
            title="Flight Records"
        ),
        y=alt.Y(
            "ORIGIN:N",
            sort="-x",
            title="Departure Airport"
        ),
        tooltip=["ORIGIN", "Total_Flights"]
    ).properties(height=400)

    st.altair_chart(
        airport_chart,
        width="stretch"
    )

    busiest = airport_summary.iloc[0]

    st.info(
        f"{busiest['ORIGIN']} has the highest flight "
        f"volume in the current selection, with "
        f"{busiest['Total_Flights']:,} records."
    )

    st.dataframe(
        airport_summary,
        hide_index=True,
        width="stretch"
    )

# AIRLINE PERFORMANCE

with airlines:

    st.header("Airline Performance Analysis")

    airline_summary = filtered.groupby(
        "AIRLINE", observed=True
    )[[
        "Total_Flights",
        "Delayed_Flights",
        "Cancelled_Flights",
        "Delay_Sum",
        "Delay_Count"
    ]].sum().reset_index()

    airline_summary["Average Delay"] = (
        airline_summary["Delay_Sum"] /
        airline_summary["Delay_Count"].replace(0, float("nan"))
    ).round(2)

    airline_summary["Delay Rate"] = (
        airline_summary["Delayed_Flights"] /
        airline_summary["Total_Flights"] * 100
    ).round(2)

    airline_summary["Cancellation Rate"] = (
        airline_summary["Cancelled_Flights"] /
        airline_summary["Total_Flights"] * 100
    ).round(2)

    selected_metric = st.selectbox(
        "Select Airline Performance Metric",
        [
            "Average Delay",
            "Delay Rate",
            "Cancellation Rate",
            "Total_Flights"
        ]
    )

    metric_title = {
        "Average Delay": "Average Departure Delay (Minutes)",
        "Delay Rate": "Delay Rate (%)",
        "Cancellation Rate": "Cancellation Rate (%)",
        "Total_Flights": "Flight Records"
    }

    airline_chart = alt.Chart(
        airline_summary
    ).mark_bar(
        cornerRadiusEnd=4,
        color="#4682B4"
    ).encode(
        x=alt.X(
            selected_metric + ":Q",
            title=metric_title[selected_metric]
        ),
        y=alt.Y(
            "AIRLINE:N",
            sort="-x",
            title="Airline"
        ),
        tooltip=[
            "AIRLINE",
            "Total_Flights",
            "Average Delay",
            "Delay Rate",
            "Cancellation Rate"
        ]
    ).properties(height=450)

    st.altair_chart(
        airline_chart,
        width="stretch"
    )

    st.dataframe(
        airline_summary[[
            "AIRLINE",
            "Total_Flights",
            "Average Delay",
            "Delay Rate",
            "Cancellation Rate"
        ]].sort_values(
            selected_metric,
            ascending=False
        ),
        hide_index=True,
        width="stretch"
    )

# SEASONAL TRENDS

with seasonal:

    st.header("Seasonal Flight Delay Trends")

    monthly_summary = filtered.groupby(
        "Month"
    )[[
        "Delay_Sum",
        "Delay_Count",
        "Total_Flights"
    ]].sum().reset_index()

    monthly_summary["Average Delay"] = (
        monthly_summary["Delay_Sum"] /
        monthly_summary["Delay_Count"].replace(0, float("nan"))
    ).round(2)

    monthly_summary["Month Name"] = (
        monthly_summary["Month"].map(
            dict(enumerate(MONTHS, start=1))
        )
    )

    monthly_chart = alt.Chart(
        monthly_summary
    ).mark_line(
        point=True,
        strokeWidth=3,
        color="#4682B4"
    ).encode(
        x=alt.X(
            "Month Name:N",
            sort=MONTHS,
            title="Month"
        ),
        y=alt.Y(
            "Average Delay:Q",
            title="Average Departure Delay (Minutes)"
        ),
        tooltip=[
            "Month Name",
            "Average Delay",
            "Total_Flights"
        ]
    ).properties(height=400)

    st.altair_chart(
        monthly_chart,
        width="stretch"
    )

    st.dataframe(
        monthly_summary[[
            "Month Name",
            "Total_Flights",
            "Average Delay"
        ]],
        hide_index=True,
        width="stretch"
    )

    st.caption(
        "Monthly averages combine the selected years. "
        "The dataset only covers January through August "
        "for 2023."
    )

# WEATHER AND DELAY CAUSES

with weather:

    st.header("Weather and Delay Cause Analysis")

    weather_flights = filtered["Weather_Flights"].sum()
    weather_minutes = filtered["Weather_Minutes"].sum()

    col1, col2 = st.columns(2)

    col1.metric(
        "Records with Weather Delays",
        f"{weather_flights:,}"
    )

    col2.metric(
        "Reported Weather Delay Minutes",
        f"{weather_minutes:,.0f}"
    )

    cause_summary = pd.DataFrame({
        "Delay Cause": [
            "Carrier",
            "Weather",
            "National Airspace System",
            "Security",
            "Late Aircraft"
        ],
        "Delay Minutes": [
            filtered["Carrier_Minutes"].sum(),
            filtered["Weather_Minutes"].sum(),
            filtered["NAS_Minutes"].sum(),
            filtered["Security_Minutes"].sum(),
            filtered["Late_Aircraft_Minutes"].sum()
        ]
    })

    cause_chart = alt.Chart(
        cause_summary
    ).mark_bar(
        cornerRadiusEnd=4
    ).encode(
        x=alt.X("Delay Minutes:Q"),
        y=alt.Y("Delay Cause:N", sort="-x"),
        color=alt.condition(
            alt.datum["Delay Cause"] == "Weather",
            alt.value("#F59E0B"),
            alt.value("#4682B4")
        ),
        tooltip=["Delay Cause", "Delay Minutes"]
    ).properties(height=350)

    st.altair_chart(
        cause_chart,
        width="stretch"
    )

    st.dataframe(
        cause_summary,
        hide_index=True,
        width="stretch"
    )

    st.caption(
        "These figures represent reported delay causes "
        "in the available flight records. Missing cause "
        "values do not contribute to the reported totals. "
        "Actual temperature, precipitation, and live "
        "weather observations are not included."
    )

# FOOTER

st.divider()

st.caption(
    "Big Data Analytics Group Project | 2026 | "
    "Powered by Apache Spark and Streamlit"
)
