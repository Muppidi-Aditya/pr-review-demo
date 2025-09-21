#!/usr/bin/env python3
"""
File Processing and Analysis System
A comprehensive system for processing, analyzing, and reporting on various file types.
"""

import os
import json
import csv
import logging
import hashlib
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Dict, Any, Optional, Union, Tuple
from dataclasses import dataclass, field
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor, as_completed
import sqlite3
from contextlib import contextmanager
import configparser
import re


# Configuration Management
class Config:
    def __init__(self, config_file: str = "config.ini"):
        self.config = configparser.ConfigParser()
        self.config_file = config_file
        self.load_config()
    
    def load_config(self):
        if not os.path.exists(self.config_file):
            self.create_default_config()
        self.config.read(self.config_file)
    
    def create_default_config(self):
        self.config['DEFAULT'] = {
            'max_file_size': '100000000',  # 100MB
            'supported_extensions': '.txt,.csv,.json,.py,.md',
            'output_directory': './output',
            'log_level': 'INFO',
            'max_workers': '4'
        }
        self.config['DATABASE'] = {
            'path': './data.db',
            'timeout': '30'
        }
        with open(self.config_file, 'w') as f:
            self.config.write(f)
    
    def get(self, section: str, key: str, fallback: Any = None):
        return self.config.get(section, key, fallback=fallback)
    
    def getint(self, section: str, key: str, fallback: int = 0):
        return self.config.getint(section, key, fallback=fallback)


# Logging Setup
def setup_logging(level: str = "INFO"):
    log_format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format=log_format,
        handlers=[
            logging.FileHandler("file_processor.log"),
            logging.StreamHandler()
        ]
    )
    return logging.getLogger(__name__)


# Data Classes
@dataclass
class FileInfo:
    path: str
    size: int
    modified_time: datetime
    file_type: str
    checksum: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)
    processing_time: float = 0.0
    
    def __post_init__(self):
        if not self.checksum:
            self.checksum = self.calculate_checksum()
    
    def calculate_checksum(self) -> str:
        hash_md5 = hashlib.md5()
        try:
            with open(self.path, "rb") as f:
                for chunk in iter(lambda: f.read(4096), b""):
                    hash_md5.update(chunk)
            return hash_md5.hexdigest()
        except Exception:
            return ""


@dataclass 
class ProcessingResult:
    file_info: FileInfo
    success: bool
    data: Any = None
    error_message: str = ""
    processing_stats: Dict[str, Any] = field(default_factory=dict)


# Abstract Base Classes
class FileProcessor(ABC):
    """Abstract base class for file processors"""
    
    def __init__(self, config: Config):
        self.config = config
        self.logger = logging.getLogger(self.__class__.__name__)
    
    @abstractmethod
    def can_process(self, file_path: str) -> bool:
        """Check if this processor can handle the given file"""
        pass
    
    @abstractmethod
    def process(self, file_info: FileInfo) -> ProcessingResult:
        """Process the file and return results"""
        pass
    
    def validate_file(self, file_path: str) -> bool:
        """Validate file before processing"""
        if not os.path.exists(file_path):
            return False
        
        file_size = os.path.getsize(file_path)
        max_size = self.config.getint('DEFAULT', 'max_file_size')
        
        return file_size <= max_size


# Concrete Processors
class TextFileProcessor(FileProcessor):
    def can_process(self, file_path: str) -> bool:
        return file_path.lower().endswith(('.txt', '.md', '.py'))
    
    def process(self, file_info: FileInfo) -> ProcessingResult:
        start_time = time.time()
        
        try:
            with open(file_info.path, 'r', encoding='utf-8', errors='ignore') as f:
                content = f.read()
            
            # Analysis
            lines = content.split('\n')
            words = content.split()
            
            stats = {
                'line_count': len(lines),
                'word_count': len(words),
                'char_count': len(content),
                'empty_lines': sum(1 for line in lines if not line.strip())
            }
            
            # Python-specific analysis
            if file_info.path.endswith('.py'):
                stats.update(self._analyze_python_file(content))
            
            processing_time = time.time() - start_time
            
            return ProcessingResult(
                file_info=file_info,
                success=True,
                data=stats,
                processing_stats={'processing_time': processing_time}
            )
        
        except Exception as e:
            self.logger.error(f"Error processing {file_info.path}: {str(e)}")
            return ProcessingResult(
                file_info=file_info,
                success=False,
                error_message=str(e)
            )
    
    def _analyze_python_file(self, content: str) -> Dict[str, int]:
        """Basic Python file analysis"""
        stats = {}
        
        # Count functions and classes
        stats['function_count'] = len(re.findall(r'^\s*def\s+\w+', content, re.MULTILINE))
        stats['class_count'] = len(re.findall(r'^\s*class\s+\w+', content, re.MULTILINE))
        stats['import_count'] = len(re.findall(r'^\s*(?:import|from)\s+', content, re.MULTILINE))
        
        # Count comments
        stats['comment_lines'] = len(re.findall(r'^\s*#', content, re.MULTILINE))
        
        return stats


class CSVFileProcessor(FileProcessor):
    def can_process(self, file_path: str) -> bool:
        return file_path.lower().endswith('.csv')
    
    def process(self, file_info: FileInfo) -> ProcessingResult:
        start_time = time.time()
        
        try:
            with open(file_info.path, 'r', encoding='utf-8') as f:
                # Detect delimiter
                sample = f.read(1024)
                f.seek(0)
                
                sniffer = csv.Sniffer()
                delimiter = sniffer.sniff(sample).delimiter
                
                reader = csv.reader(f, delimiter=delimiter)
                rows = list(reader)
            
            if not rows:
                raise ValueError("Empty CSV file")
            
            headers = rows[0]
            data_rows = rows[1:]
            
            stats = {
                'row_count': len(data_rows),
                'column_count': len(headers),
                'headers': headers,
                'delimiter': delimiter,
                'has_header': True
            }
            
            # Column analysis
            if data_rows:
                stats['column_analysis'] = self._analyze_columns(data_rows, headers)
            
            processing_time = time.time() - start_time
            
            return ProcessingResult(
                file_info=file_info,
                success=True,
                data=stats,
                processing_stats={'processing_time': processing_time}
            )
        
        except Exception as e:
            self.logger.error(f"Error processing CSV {file_info.path}: {str(e)}")
            return ProcessingResult(
                file_info=file_info,
                success=False,
                error_message=str(e)
            )
    
    def _analyze_columns(self, data_rows: List[List[str]], headers: List[str]) -> Dict[str, Dict]:
        """Analyze each column in the CSV"""
        analysis = {}
        
        for i, header in enumerate(headers):
            column_data = [row[i] if i < len(row) else '' for row in data_rows]
            
            # Basic stats
            non_empty = [val for val in column_data if val.strip()]
            
            analysis[header] = {
                'non_empty_count': len(non_empty),
                'empty_count': len(column_data) - len(non_empty),
                'unique_values': len(set(non_empty)),
            }
            
            # Try to detect data type
            if non_empty:
                analysis[header]['data_type'] = self._detect_data_type(non_empty[:100])
        
        return analysis
    
    def _detect_data_type(self, values: List[str]) -> str:
        """Simple data type detection"""
        numeric_count = 0
        date_count = 0
        
        for value in values:
            if value.strip().replace('.', '').replace('-', '').isdigit():
                numeric_count += 1
            elif self._is_date_like(value):
                date_count += 1
        
        total = len(values)
        if numeric_count / total > 0.8:
            return 'numeric'
        elif date_count / total > 0.8:
            return 'date'
        else:
            return 'text'
    
    def _is_date_like(self, value: str) -> bool:
        """Simple date detection"""
        date_patterns = [
            r'\d{4}-\d{2}-\d{2}',
            r'\d{2}/\d{2}/\d{4}',
            r'\d{2}-\d{2}-\d{4}'
        ]
        
        return any(re.match(pattern, value.strip()) for pattern in date_patterns)


class JSONFileProcessor(FileProcessor):
    def can_process(self, file_path: str) -> bool:
        return file_path.lower().endswith('.json')
    
    def process(self, file_info: FileInfo) -> ProcessingResult:
        start_time = time.time()
        
        try:
            with open(file_info.path, 'r', encoding='utf-8') as f:
                data = json.load(f)
            
            stats = {
                'structure_type': type(data).__name__,
                'size_info': self._analyze_json_structure(data)
            }
            
            processing_time = time.time() - start_time
            
            return ProcessingResult(
                file_info=file_info,
                success=True,
                data=stats,
                processing_stats={'processing_time': processing_time}
            )
        
        except Exception as e:
            self.logger.error(f"Error processing JSON {file_info.path}: {str(e)}")
            return ProcessingResult(
                file_info=file_info,
                success=False,
                error_message=str(e)
            )
    
    def _analyze_json_structure(self, data: Any, max_depth: int = 10) -> Dict[str, Any]:
        """Analyze JSON structure recursively"""
        if max_depth <= 0:
            return {'max_depth_reached': True}
        
        if isinstance(data, dict):
            return {
                'type': 'object',
                'key_count': len(data),
                'keys': list(data.keys())[:20],  # Limit for performance
                'nested_structures': {
                    k: self._analyze_json_structure(v, max_depth - 1)
                    for k, v in list(data.items())[:5]  # Analyze first 5 items
                }
            }
        elif isinstance(data, list):
            return {
                'type': 'array',
                'length': len(data),
                'item_types': list(set(type(item).__name__ for item in data[:100]))
            }
        else:
            return {
                'type': type(data).__name__,
                'value': str(data)[:100] if len(str(data)) > 100 else str(data)
            }


# Database Manager
class DatabaseManager:
    def __init__(self, config: Config):
        self.config = config
        self.db_path = config.get('DATABASE', 'path')
        self.timeout = config.getint('DATABASE', 'timeout')
        self.logger = logging.getLogger(self.__class__.__name__)
        self.init_database()
    
    def init_database(self):
        """Initialize database tables"""
        with self.get_connection() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS processed_files (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    file_path TEXT UNIQUE NOT NULL,
                    file_size INTEGER,
                    modified_time TEXT,
                    file_type TEXT,
                    checksum TEXT,
                    processing_time REAL,
                    success BOOLEAN,
                    error_message TEXT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
            """)
            
            conn.execute("""
                CREATE TABLE IF NOT EXISTS processing_stats (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    file_id INTEGER,
                    stat_name TEXT,
                    stat_value TEXT,
                    FOREIGN KEY (file_id) REFERENCES processed_files (id)
                )
            """)
    
    @contextmanager
    def get_connection(self):
        """Context manager for database connections"""
        conn = None
        try:
            conn = sqlite3.connect(self.db_path, timeout=self.timeout)
            conn.row_factory = sqlite3.Row
            yield conn
            conn.commit()
        except Exception as e:
            if conn:
                conn.rollback()
            self.logger.error(f"Database error: {str(e)}")
            raise
        finally:
            if conn:
                conn.close()
    
    def save_result(self, result: ProcessingResult):
        """Save processing result to database"""
        with self.get_connection() as conn:
            cursor = conn.execute("""
                INSERT OR REPLACE INTO processed_files 
                (file_path, file_size, modified_time, file_type, checksum, 
                 processing_time, success, error_message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                result.file_info.path,
                result.file_info.size,
                result.file_info.modified_time.isoformat(),
                result.file_info.file_type,
                result.file_info.checksum,
                result.processing_stats.get('processing_time', 0),
                result.success,
                result.error_message
            ))
            
            file_id = cursor.lastrowid
            
            # Save statistics
            if result.success and result.data:
                self._save_stats(conn, file_id, result.data)
    
    def _save_stats(self, conn, file_id: int, stats: Dict[str, Any]):
        """Save statistics to database"""
        for key, value in stats.items():
            conn.execute("""
                INSERT INTO processing_stats (file_id, stat_name, stat_value)
                VALUES (?, ?, ?)
            """, (file_id, key, json.dumps(value)))
    
    def get_processed_files(self, limit: int = 100) -> List[Dict]:
        """Get list of processed files"""
        with self.get_connection() as conn:
            cursor = conn.execute("""
                SELECT * FROM processed_files 
                ORDER BY created_at DESC 
                LIMIT ?
            """, (limit,))
            return [dict(row) for row in cursor.fetchall()]


# Main File Processing System
class FileProcessingSystem:
    def __init__(self, config_file: str = "config.ini"):
        self.config = Config(config_file)
        self.logger = setup_logging(self.config.get('DEFAULT', 'log_level'))
        self.db_manager = DatabaseManager(self.config)
        
        # Initialize processors
        self.processors = [
            TextFileProcessor(self.config),
            CSVFileProcessor(self.config),
            JSONFileProcessor(self.config)
        ]
        
        # Thread safety
        self.lock = threading.Lock()
        self.processed_count = 0
        self.failed_count = 0
    
    def discover_files(self, directory: str, recursive: bool = True) -> List[str]:
        """Discover files in directory"""
        supported_extensions = self.config.get('DEFAULT', 'supported_extensions').split(',')
        files = []
        
        path = Path(directory)
        if not path.exists():
            raise ValueError(f"Directory {directory} does not exist")
        
        pattern = "**/*" if recursive else "*"
        
        for file_path in path.glob(pattern):
            if file_path.is_file():
                if any(str(file_path).lower().endswith(ext.strip()) for ext in supported_extensions):
                    files.append(str(file_path))
        
        self.logger.info(f"Discovered {len(files)} files in {directory}")
        return files
    
    def create_file_info(self, file_path: str) -> FileInfo:
        """Create FileInfo object from file path"""
        stat = os.stat(file_path)
        return FileInfo(
            path=file_path,
            size=stat.st_size,
            modified_time=datetime.fromtimestamp(stat.st_mtime),
            file_type=Path(file_path).suffix.lower()
        )
    
    def process_file(self, file_path: str) -> ProcessingResult:
        """Process a single file"""
        file_info = self.create_file_info(file_path)
        
        # Find appropriate processor
        processor = None
        for proc in self.processors:
            if proc.can_process(file_path) and proc.validate_file(file_path):
                processor = proc
                break
        
        if not processor:
            return ProcessingResult(
                file_info=file_info,
                success=False,
                error_message="No suitable processor found"
            )
        
        # Process file
        result = processor.process(file_info)
        
        # Update counters
        with self.lock:
            if result.success:
                self.processed_count += 1
            else:
                self.failed_count += 1
        
        # Save to database
        try:
            self.db_manager.save_result(result)
        except Exception as e:
            self.logger.error(f"Failed to save result for {file_path}: {str(e)}")
        
        return result
    
    def process_directory(self, directory: str, parallel: bool = True) -> Dict[str, Any]:
        """Process all files in directory"""
        start_time = time.time()
        files = self.discover_files(directory)
        
        if not files:
            return {
                'total_files': 0,
                'processed': 0,
                'failed': 0,
                'processing_time': 0,
                'results': []
            }
        
        results = []
        
        if parallel:
            max_workers = self.config.getint('DEFAULT', 'max_workers')
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                future_to_file = {
                    executor.submit(self.process_file, file_path): file_path
                    for file_path in files
                }
                
                for future in as_completed(future_to_file):
                    file_path = future_to_file[future]
                    try:
                        result = future.result()
                        results.append(result)
                        self.logger.info(f"Processed {file_path}: {'SUCCESS' if result.success else 'FAILED'}")
                    except Exception as e:
                        self.logger.error(f"Exception processing {file_path}: {str(e)}")
        else:
            for file_path in files:
                result = self.process_file(file_path)
                results.append(result)
                self.logger.info(f"Processed {file_path}: {'SUCCESS' if result.success else 'FAILED'}")
        
        processing_time = time.time() - start_time
        
        return {
            'total_files': len(files),
            'processed': self.processed_count,
            'failed': self.failed_count,
            'processing_time': processing_time,
            'results': results
        }
    
    def generate_report(self, output_path: str = None):
        """Generate processing report"""
        if not output_path:
            output_path = os.path.join(self.config.get('DEFAULT', 'output_directory'), 'report.json')
        
        # Ensure output directory exists
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        
        # Get processed files from database
        processed_files = self.db_manager.get_processed_files()
        
        # Generate summary statistics
        successful_files = [f for f in processed_files if f['success']]
        failed_files = [f for f in processed_files if not f['success']]
        
        report = {
            'generated_at': datetime.now().isoformat(),
            'summary': {
                'total_files': len(processed_files),
                'successful': len(successful_files),
                'failed': len(failed_files),
                'success_rate': len(successful_files) / len(processed_files) if processed_files else 0
            },
            'file_types': self._analyze_file_types(processed_files),
            'processing_times': self._analyze_processing_times(successful_files),
            'errors': self._analyze_errors(failed_files)
        }
        
        # Save report
        with open(output_path, 'w') as f:
            json.dump(report, f, indent=2)
        
        self.logger.info(f"Report generated: {output_path}")
        return report
    
    def _analyze_file_types(self, files: List[Dict]) -> Dict[str, int]:
        """Analyze distribution of file types"""
        types = {}
        for file_info in files:
            file_type = file_info.get('file_type', 'unknown')
            types[file_type] = types.get(file_type, 0) + 1
        return types
    
    def _analyze_processing_times(self, files: List[Dict]) -> Dict[str, float]:
        """Analyze processing time statistics"""
        times = [f.get('processing_time', 0) for f in files if f.get('processing_time')]
        
        if not times:
            return {}
        
        return {
            'min': min(times),
            'max': max(times),
            'avg': sum(times) / len(times),
            'total': sum(times)
        }
    
    def _analyze_errors(self, failed_files: List[Dict]) -> Dict[str, int]:
        """Analyze error patterns"""
        errors = {}
        for file_info in failed_files:
            error = file_info.get('error_message', 'Unknown error')
            errors[error] = errors.get(error, 0) + 1
        return errors


# CLI Interface
def main():
    """Main function for CLI usage"""
    import argparse
    
    parser = argparse.ArgumentParser(description="File Processing and Analysis System")
    parser.add_argument("directory", help="Directory to process")
    parser.add_argument("--config", default="config.ini", help="Configuration file")
    parser.add_argument("--parallel", action="store_true", help="Enable parallel processing")
    parser.add_argument("--report", help="Output path for report")
    parser.add_argument("--recursive", action="store_true", default=True, help="Process subdirectories")
    
    args = parser.parse_args()
    
    try:
        # Initialize system
        system = FileProcessingSystem(args.config)
        
        # Process directory
        results = system.process_directory(args.directory, parallel=args.parallel)
        
        print(f"\nProcessing Complete:")
        print(f"Total files: {results['total_files']}")
        print(f"Processed: {results['processed']}")
        print(f"Failed: {results['failed']}")
        print(f"Processing time: {results['processing_time']:.2f} seconds")
        
        # Generate report
        if args.report or results['total_files'] > 0:
            report = system.generate_report(args.report)
            print(f"Report saved to: {args.report or 'output/report.json'}")
    
    except Exception as e:
        print(f"Error: {str(e)}")
        return 1
    
    return 0


if __name__ == "__main__":
    exit(main())