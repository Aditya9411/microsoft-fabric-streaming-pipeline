# 🚀 Real-Time Streaming Pipeline — Microsoft Fabric

## Project Overview
End-to-end real-time streaming data pipeline built on Microsoft Fabric
ingesting live London bicycle availability data.

## Architecture
```
Eventstream (Bicycles Sample Data)
        ↓
raw_bike_events1 (Bronze - Delta Table)
        ↓
PySpark Notebook Transformation
        ↓
gold_bike_stats (Gold - Delta Table)
        ↓
Power BI Dashboard
```

## Tech Stack
- Microsoft Fabric Eventstream
- Delta Lakehouse (Medallion Architecture)
- PySpark (Fabric Notebook)
- Power BI Semantic Model & Dashboard

## Key Insights
- 12.63 avg bikes available per station
- 49.4% average bike availability across London
- Neighbourhood-level breakdown with interactive filtering

## Project Structure
```
├── notebook/
│   └── bike_transformation.ipynb
├── screenshots/
│   ├── eventstream.png
│   ├── lakehouse.png
│   └── dashboard.png
└── README.md
```

## Author
**Aditya Tomar**
MSc Data Analytics — National College of Ireland 🎓
DP-700 Microsoft Fabric Analytics Engineer (in progress)

[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-blue)](https://linkedin.com/in/yourprofile)
