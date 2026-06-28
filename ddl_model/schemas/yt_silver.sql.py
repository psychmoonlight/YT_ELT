# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- SCHEMA (DATABASE) CREATION
# MAGIC -- ============================================================
# MAGIC CREATE DATABASE IF NOT EXISTS yt_silver
# MAGIC COMMENT 'Silver layer - append transformed  data from Bronze layer';
# MAGIC
# MAGIC