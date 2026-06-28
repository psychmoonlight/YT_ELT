# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- SCHEMA (DATABASE) CREATION
# MAGIC -- ============================================================
# MAGIC CREATE DATABASE IF NOT EXISTS yt_bronze
# MAGIC COMMENT 'Bronze layer - raw append only data from YouTube API';
# MAGIC
# MAGIC