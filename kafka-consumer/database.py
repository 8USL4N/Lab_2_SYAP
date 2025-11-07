from sqlalchemy import create_engine, MetaData, Table, Column, String, Integer, Float, Boolean, DateTime, text, inspect
from sqlalchemy.exc import SQLAlchemyError
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class DatabaseManager:
    def __init__(self, connection_string: str):
        try:
            self.engine = create_engine(connection_string)
            self.metadata = MetaData()
            
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("✅ Database connection established")
        except Exception as e:
            logger.error(f"❌ Database connection failed: {e}")
            raise
    
    def get_sqlalchemy_type(self, data_type: str):
        type_mapping = {
            'string': String(255),
            'integer': Integer,
            'float': Float,
            'boolean': Boolean,
            'date': DateTime
        }
        return type_mapping.get(data_type, String(255))
    
    def table_exists(self, table_name: str):
        """Проверяет существование таблицы"""
        inspector = inspect(self.engine)
        return inspector.has_table(table_name)
    
    def create_table(self, table_name: str, columns: list):
        try:
            table_name_lower = table_name.lower()
            
            if self.table_exists(table_name_lower):
                logger.info(f"ℹ️ Table {table_name_lower} already exists")
                return True
            
            table_columns = []
            
            for col_def in columns:
                col_type = self.get_sqlalchemy_type(col_def['data_type'])
                column_name_lower = col_def['name'].lower().strip()
                table_columns.append(Column(column_name_lower, col_type))
            
            table = Table(table_name_lower, self.metadata, *table_columns)
            self.metadata.create_all(self.engine)
            
            logger.info(f"✅ Table '{table_name_lower}' created successfully with {len(columns)} columns")
            return True
            
        except SQLAlchemyError as e:
            logger.error(f"❌ Error creating table {table_name}: {str(e)}")
            return False

    def insert_data(self, table_name: str, data: list):
        try:
            table_name_lower = table_name.lower()
            
            with self.engine.connect() as conn:
                self.metadata.clear()
                table = Table(table_name_lower, self.metadata, autoload_with=self.engine)
                
                normalized_data = []
                for record in data:
                    normalized_record = {}
                    for key, value in record.items():
                        normalized_key = key.lower().strip()
                        normalized_record[normalized_key] = value
                    normalized_data.append(normalized_record)
                
                for record in normalized_data:
                    insert_stmt = table.insert().values(**record)
                    conn.execute(insert_stmt)
                
                conn.commit()
                logger.info(f"✅ Inserted {len(data)} records into {table_name_lower}")
                return True
                
        except SQLAlchemyError as e:
            logger.error(f"❌ Error inserting data into {table_name}: {str(e)}")
            return False

    def get_table_columns(self, table_name: str):
        """Получает список колонок таблицы"""
        try:
            inspector = inspect(self.engine)
            columns = inspector.get_columns(table_name.lower())
            return [col['name'] for col in columns]
        except SQLAlchemyError as e:
            logger.error(f"❌ Error getting columns for {table_name}: {str(e)}")
            return []

    def drop_table(self, table_name: str):
        """Удаляет таблицу (для тестирования)"""
        try:
            table_name_lower = table_name.lower()
            if self.table_exists(table_name_lower):
                table = Table(table_name_lower, self.metadata, autoload_with=self.engine)
                table.drop(self.engine)
                logger.info(f"✅ Table {table_name_lower} dropped")
                return True
            else:
                logger.info(f"ℹ️ Table {table_name_lower} does not exist")
                return False
        except SQLAlchemyError as e:
            logger.error(f"❌ Error dropping table {table_name}: {str(e)}")
            return False