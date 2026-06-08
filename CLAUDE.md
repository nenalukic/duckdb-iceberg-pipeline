# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository Purpose

This is a blog post repository, not a software project. It contains a single long-form technical article about DuckDB vs Apache Spark, three data visualization images referenced within the article, and a thumbnail.

## Content Structure

- `DuckDB_ The Death of Small-Scale Spark.md` — the full article, ~4,400 words
- `Visual 1.png` — architecture diagram (DuckDB in-process vs Spark driver/cluster chain)
- `Visual 2.png` — benchmark comparison table across four independent studies
- `Visual 3.png` — three-zone decision framework (DuckDB vs overlap vs Spark)
- `thumbnail_duckdb_article.jpg` — article thumbnail

Images are embedded in the Markdown via `![][image1]`, `![][image2]`, `![][image3]` reference-style links — the image files are the targets.

## Git Commit Rules

- Do not add co-author lines, attribution lines, or any mention of Claude or AI tools to commit messages.

## Article Content Notes

- The article is factual/practitioner-oriented; claims cite named sources with dates (DataExpert.io, Digital Turbine, Miles Cole LakeBench, endjin)
- Code samples use DuckDB v1.4.0+ (Iceberg write support) and v1.5.3+ (MERGE INTO against REST catalogs)
- The article explicitly references features verified against DuckDB v1.5.3 release (May 2026)
- All Python examples use `uv` for package management, not pip/poetry
