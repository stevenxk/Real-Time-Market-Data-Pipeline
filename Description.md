#5 — Real-time trade analysis
The objective of this project is to design and implement a data pipeline that integrates two market data sources from Finnhub: a real-time trade stream delivered through the WebSocket API and a company news feed delivered through the company news endpoint. The trade stream provides live trade updates for subscribed symbols, while the news endpoint provides recent company-related articles that can be retrieved for a specified ticker and date range.

Your team will build an end-to-end pipeline that receives trade events continuously, ingests company news periodically, and produces curated datasets for downstream analysis. The key requirement in this project is that the downstream application must use both sources together. The purpose is not only to collect market activity and news independently, but to support analyses that relate price or trading behavior to the timing and content of company-specific news.

Because the sources operate at different speeds and granularities, the pipeline should be designed to handle continuous event ingestion for trades and scheduled retrieval for news. You should also anticipate ambiguity in the data, including duplicated news articles, delayed publication, out-of-order trade messages, missing fields, and difficulty defining exactly which trades should be considered “related” to a given news item. The design should allow additional symbols, broader watchlists, or new streaming event types without major redesign, the data model should support adding sentiment scores or article classification in later stages

Examples of Downstream Data Requirements
The curated data should support downstream processes that explicitly combine streaming trades with company news:

News-to-Market Reaction Analysis: support analysis of trading behavior before and after a news event, enable comparison of price movement and volume around publication time
Event-Centered Windows: provide a mechanism to group trades into time windows surrounding each news article, such as 15 minutes before publication and 60 minutes after publication, the exact window definition may be treated as an assumption
Abnormal Activity Detection: enable downstream logic to identify unusual price changes or trading volume associated with recent news, support simple baseline comparisons against prior intra-day activity
Unified Company Event View: provide a company-level view that combines trade summaries and recent news events, allow analysts to query all relevant market and news activity for a ticker over a selected period
Screening and Monitoring: support dashboards or alerts for symbols with both high news activity and strong market reaction, allow flexible thresholds for what constitutes “high” activity
Historical Replay and Backtesting: preserve enough raw and curated data to reconstruct how the market reacted to past news events, support exploratory work on simple event-driven trading or monitoring strategies
API sources:
trades:https://finnhub.io/docs/api/websocket-trades
news:https://finnhub.io/docs/api/company-news