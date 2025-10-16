"""
DATA PIPELINE ENGINE - Data Engineering Project inspired by CS 61A

This project implements a complete data processing system,
utilizing all key concepts from UC Berkeley CS 61A:
- Data abstraction
- Recursion
- Higher-order functions
- Streams (lazy evaluation)
- Function composition
- Memoization
- Immutability
"""

from typing import Any, Callable, Iterator, Dict, List, Optional
from functools import wraps
from copy import deepcopy
import json
from datetime import datetime


# =============================================================================
# 1. DATA ABSTRACTION - Data Abstraction (CS 61A Chapter 2.1)
# =============================================================================

class DataRecord:
    """
    Abstraction representing a single data record.
    Uses selectors and constructors (CS 61A pattern).
    """
    
    def __init__(self, data: Dict[str, Any], schema: List[str]):
        """Constructor - creates record with data and schema"""
        self._data = data
        self._schema = schema
    
    def get_field(self, field_name: str) -> Any:
        """Selector - retrieves field value"""
        if field_name not in self._schema:
            raise ValueError(f"Field {field_name} not in schema")
        return self._data.get(field_name)
    
    def set_field(self, field_name: str, value: Any) -> 'DataRecord':
        """
        Immutable update - returns new record (CS 61A immutability)
        Does not modify the original record!
        """
        new_data = deepcopy(self._data)
        new_data[field_name] = value
        return DataRecord(new_data, self._schema + [field_name] if field_name not in self._schema else self._schema)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary"""
        return deepcopy(self._data)
    
    def __repr__(self):
        return f"DataRecord({self._data})"


# =============================================================================
# 2. RECURSION - Recursive Data Processing (CS 61A Chapter 1.7)
# =============================================================================

def flatten_nested_data(data: Any, prefix: str = '') -> Dict[str, Any]:
    """
    Recursively flattens nested data structures.
    Inspired by tree recursion from CS 61A.
    
    Example:
        {'user': {'name': 'John', 'address': {'city': 'Warsaw'}}}
        ->
        {'user.name': 'John', 'user.address.city': 'Warsaw'}
    """
    if not isinstance(data, dict):
        return {prefix: data} if prefix else {}
    
    result = {}
    for key, value in data.items():
        new_key = f"{prefix}.{key}" if prefix else key
        
        if isinstance(value, dict):
            # Recursive call for nested dicts
            result.update(flatten_nested_data(value, new_key))
        elif isinstance(value, list):
            # Handle lists
            for i, item in enumerate(value):
                result.update(flatten_nested_data(item, f"{new_key}[{i}]"))
        else:
            result[new_key] = value
    
    return result


def count_nested_fields(data: Dict) -> int:
    """
    Recursively counts all fields in nested structure.
    Tree recursion pattern from CS 61A.
    """
    if not isinstance(data, dict):
        return 1
    
    return sum(count_nested_fields(v) for v in data.values())


# =============================================================================
# 3. HIGHER-ORDER FUNCTIONS - Map/Filter/Reduce (CS 61A Chapter 1.6)
# =============================================================================

class DataStream:
    """
    Class representing a data stream with higher-order operations.
    Implements pattern from CS 61A using map/filter/reduce.
    """
    
    def __init__(self, data: List[Any]):
        self._data = data
    
    def map(self, fn: Callable) -> 'DataStream':
        """Map - transform each element (CS 61A map)"""
        return DataStream([fn(x) for x in self._data])
    
    def filter(self, predicate: Callable) -> 'DataStream':
        """Filter - filter elements (CS 61A filter)"""
        return DataStream([x for x in self._data if predicate(x)])
    
    def reduce(self, combiner: Callable, start: Any) -> Any:
        """
        Reduce - aggregate elements (CS 61A reduce/accumulate)
        
        Example:
            stream.reduce(lambda acc, x: acc + x, 0)  # sum
            stream.reduce(lambda acc, x: acc * x, 1)  # product
        """
        result = start
        for x in self._data:
            result = combiner(result, x)
        return result
    
    def group_by(self, key_fn: Callable) -> Dict[Any, List[Any]]:
        """
        Group by - group by key.
        Uses reduce pattern from CS 61A.
        """
        def grouper(acc, item):
            key = key_fn(item)
            if key not in acc:
                acc[key] = []
            acc[key].append(item)
            return acc
        
        return self.reduce(grouper, {})
    
    def collect(self) -> List[Any]:
        """Materialize stream to list"""
        return self._data
    
    def __repr__(self):
        return f"DataStream({self._data})"


# =============================================================================
# 4. LAZY EVALUATION - Streams/Generators (CS 61A Chapter 4.2)
# =============================================================================

def lazy_data_reader(filepath: str) -> Iterator[Dict]:
    """
    Generator - lazy data reading (CS 61A streams).
    Does not load entire file into memory!
    
    This is a key concept in data engineering for large datasets.
    """
    try:
        with open(filepath, 'r') as f:
            for line in f:
                if line.strip():
                    yield json.loads(line)
    except FileNotFoundError:
        # For demo - generate sample data
        for i in range(10):
            yield {
                'id': i,
                'value': i * 10,
                'timestamp': datetime.now().isoformat()
            }


def infinite_sequence(start: int = 0, step: int = 1) -> Iterator[int]:
    """
    Infinite sequence (CS 61A infinite streams).
    Demonstration of lazy evaluation.
    """
    current = start
    while True:
        yield current
        current += step


def take(n: int, stream: Iterator) -> List:
    """
    Take n elements from stream (CS 61A take).
    """
    result = []
    for _ in range(n):
        try:
            result.append(next(stream))
        except StopIteration:
            break
    return result


# =============================================================================
# 5. FUNCTION COMPOSITION - Function Composition (CS 61A Chapter 1.6)
# =============================================================================

def compose(*functions):
    """
    Function composition (CS 61A compose).
    compose(f, g, h)(x) = f(g(h(x)))
    """
    def composed(x):
        result = x
        for fn in reversed(functions):
            result = fn(result)
        return result
    return composed


class Pipeline:
    """
    Data Pipeline using function composition.
    Inspired by compose from CS 61A.
    """
    
    def __init__(self):
        self._transformations = []
    
    def add_step(self, name: str, fn: Callable) -> 'Pipeline':
        """Add transformation step to pipeline"""
        self._transformations.append((name, fn))
        return self
    
    def execute(self, data: Any) -> Any:
        """Execute all transformations in order"""
        result = data
        for name, fn in self._transformations:
            print(f"Executing step: {name}")
            result = fn(result)
        return result
    
    def __repr__(self):
        steps = " -> ".join([name for name, _ in self._transformations])
        return f"Pipeline({steps})"


# =============================================================================
# 6. MEMOIZATION - Memoization (CS 61A Chapter 2.8)
# =============================================================================

def memoize(fn):
    """
    Memoization decorator (CS 61A memo).
    Caches function results for optimization.
    """
    cache = {}
    
    @wraps(fn)
    def memoized(*args):
        if args not in cache:
            print(f"Cache MISS for {fn.__name__}{args}")
            cache[args] = fn(*args)
        else:
            print(f"Cache HIT for {fn.__name__}{args}")
        return cache[args]
    
    memoized.cache = cache  # Access to cache
    return memoized


@memoize
def expensive_transformation(data: str) -> str:
    """
    Simulation of expensive data transformation.
    Thanks to memoization, subsequent calls use cache.
    """
    import time
    time.sleep(0.1)  # Simulate expensive operation
    return data.upper()


# =============================================================================
# 7. ETL PIPELINE - Extract, Transform, Load
# =============================================================================

class ETLPipeline:
    """
    Complete ETL Pipeline combining all CS 61A concepts.
    """
    
    def __init__(self, name: str):
        self.name = name
        self.pipeline = Pipeline()
    
    def extract(self, source: str) -> 'ETLPipeline':
        """Extract - read data (lazy evaluation)"""
        def extract_fn(data):
            print(f"Extracting from {source}...")
            return list(lazy_data_reader(source))
        
        self.pipeline.add_step("Extract", extract_fn)
        return self
    
    def transform(self, fn: Callable) -> 'ETLPipeline':
        """Transform - data transformation (higher-order functions)"""
        def transform_fn(data):
            print("Transforming data...")
            stream = DataStream(data)
            return fn(stream).collect()
        
        self.pipeline.add_step("Transform", transform_fn)
        return self
    
    def filter_records(self, predicate: Callable) -> 'ETLPipeline':
        """Filter - filter records"""
        def filter_fn(data):
            print("Filtering records...")
            return DataStream(data).filter(predicate).collect()
        
        self.pipeline.add_step("Filter", filter_fn)
        return self
    
    def aggregate(self, key_fn: Callable, agg_fn: Callable) -> 'ETLPipeline':
        """Aggregate - data aggregation (reduce pattern)"""
        def aggregate_fn(data):
            print("Aggregating data...")
            stream = DataStream(data)
            grouped = stream.group_by(key_fn)
            return {k: agg_fn(v) for k, v in grouped.items()}
        
        self.pipeline.add_step("Aggregate", aggregate_fn)
        return self
    
    def load(self, destination: str) -> 'ETLPipeline':
        """Load - save data"""
        def load_fn(data):
            print(f"Loading to {destination}...")
            # In real system: save to database/file
            return data
        
        self.pipeline.add_step("Load", load_fn)
        return self
    
    def run(self, initial_data: Any = None):
        """Run entire pipeline"""
        print(f"\n{'='*60}")
        print(f"Running ETL Pipeline: {self.name}")
        print(f"{'='*60}\n")
        return self.pipeline.execute(initial_data)


# =============================================================================
# 8. USAGE EXAMPLES - Demo of all concepts
# =============================================================================

def demo_data_abstraction():
    """Demo: Data abstraction (CS 61A 2.1)"""
    print("\n" + "="*60)
    print("DEMO 1: Data Abstraction")
    print("="*60)
    
    # Create record
    record = DataRecord(
        {'user_id': 1, 'name': 'John Doe', 'age': 30},
        ['user_id', 'name', 'age']
    )
    
    print(f"Original record: {record}")
    print(f"Name: {record.get_field('name')}")
    
    # Immutable update
    updated = record.set_field('age', 31)
    print(f"Updated record: {updated}")
    print(f"Original unchanged: {record}")


def demo_recursion():
    """Demo: Recursion (CS 61A 1.7)"""
    print("\n" + "="*60)
    print("DEMO 2: Recursion (Tree Recursion)")
    print("="*60)
    
    nested_data = {
        'user': {
            'name': 'John',
            'contact': {
                'email': 'john@example.com',
                'address': {
                    'city': 'Warsaw',
                    'country': 'Poland'
                }
            }
        },
        'orders': [
            {'id': 1, 'total': 100},
            {'id': 2, 'total': 200}
        ]
    }
    
    print("Nested data:")
    print(json.dumps(nested_data, indent=2))
    
    print("\nFlattened:")
    flat = flatten_nested_data(nested_data)
    for k, v in flat.items():
        print(f"  {k}: {v}")
    
    print(f"\nTotal fields: {count_nested_fields(nested_data)}")


def demo_higher_order():
    """Demo: Higher-order functions (CS 61A 1.6)"""
    print("\n" + "="*60)
    print("DEMO 3: Higher-Order Functions (Map/Filter/Reduce)")
    print("="*60)
    
    # Sample transaction data
    transactions = [
        {'id': 1, 'amount': 100, 'category': 'food'},
        {'id': 2, 'amount': 50, 'category': 'transport'},
        {'id': 3, 'amount': 200, 'category': 'food'},
        {'id': 4, 'amount': 150, 'category': 'entertainment'},
        {'id': 5, 'amount': 80, 'category': 'transport'},
    ]
    
    stream = DataStream(transactions)
    
    # Map: add VAT 23%
    print("\n1. Map - add VAT 23%:")
    with_vat = stream.map(lambda x: {**x, 'with_vat': x['amount'] * 1.23})
    print(with_vat.collect()[:2])
    
    # Filter: only large transactions
    print("\n2. Filter - transactions > 100:")
    large = stream.filter(lambda x: x['amount'] > 100)
    print(large.collect())
    
    # Reduce: sum all amounts
    print("\n3. Reduce - sum of amounts:")
    total = stream.reduce(lambda acc, x: acc + x['amount'], 0)
    print(f"Total: {total}")
    
    # Group by: group by category
    print("\n4. Group by category:")
    grouped = stream.group_by(lambda x: x['category'])
    for category, items in grouped.items():
        total = sum(t['amount'] for t in items)
        print(f"  {category}: {total} (transactions: {len(items)})")


def demo_lazy_evaluation():
    """Demo: Lazy evaluation (CS 61A 4.2)"""
    print("\n" + "="*60)
    print("DEMO 4: Lazy Evaluation (Streams)")
    print("="*60)
    
    print("\n1. Infinite sequence (first 10):")
    infinite = infinite_sequence(start=0, step=5)
    first_10 = take(10, infinite)
    print(first_10)
    
    print("\n2. Lazy reading (processing on-the-fly):")
    lazy_stream = lazy_data_reader('data.jsonl')
    
    # Process only 3 records, rest is not loaded!
    for i, record in enumerate(lazy_stream):
        if i >= 3:
            break
        print(f"  Processing record {i}: {record}")


def demo_composition():
    """Demo: Function composition (CS 61A 1.6)"""
    print("\n" + "="*60)
    print("DEMO 5: Function Composition")
    print("="*60)
    
    # Simple functions
    add_10 = lambda x: x + 10
    multiply_2 = lambda x: x * 2
    square = lambda x: x ** 2
    
    # Composition
    transform = compose(square, multiply_2, add_10)
    
    result = transform(5)  # (5 + 10) * 2 = 30, 30^2 = 900
    print(f"\ncompose(square, multiply_2, add_10)(5) = {result}")
    print("Execution: (5 + 10) * 2 = 30, then 30^2 = 900")


def demo_memoization():
    """Demo: Memoization (CS 61A 2.8)"""
    print("\n" + "="*60)
    print("DEMO 6: Memoization (Caching)")
    print("="*60)
    
    print("\nFirst call (cache miss):")
    result1 = expensive_transformation("hello")
    print(f"Result: {result1}")
    
    print("\nSecond call (cache hit):")
    result2 = expensive_transformation("hello")
    print(f"Result: {result2}")
    
    print("\nCache contents:")
    print(expensive_transformation.cache)


def demo_etl_pipeline():
    """Demo: Complete ETL Pipeline"""
    print("\n" + "="*60)
    print("DEMO 7: Complete ETL Pipeline")
    print("="*60)
    
    # Create ETL pipeline
    etl = ETLPipeline("User Analytics Pipeline")
    
    result = (etl
        .extract("users.jsonl")
        .filter_records(lambda x: x['value'] > 50)  # Only large values
        .transform(lambda stream: stream.map(lambda x: {
            **x,
            'value_doubled': x['value'] * 2,
            'processed_at': datetime.now().isoformat()
        }))
        .aggregate(
            key_fn=lambda x: 'high' if x['value'] > 70 else 'medium',
            agg_fn=lambda items: {
                'count': len(items),
                'avg_value': sum(i['value'] for i in items) / len(items)
            }
        )
        .load("analytics_output.json")
        .run()
    )
    
    print("\nFinal Result:")
    print(json.dumps(result, indent=2))


# =============================================================================
# MAIN - Run all demos
# =============================================================================

if __name__ == "__main__":
    print("\n" + "🚀"*30)
    print("DATA PIPELINE ENGINE - CS 61A Concepts in Action")
    print("🚀"*30)
    
    # Run all demos
    demo_data_abstraction()
    demo_recursion()
    demo_higher_order()
    demo_lazy_evaluation()
    demo_composition()
    demo_memoization()
    demo_etl_pipeline()
    
    print("\n" + "✅"*30)
    print("All demos completed successfully!")
    print("✅"*30 + "\n")
    
    print("\n" + "="*60)
    print("SUMMARY OF CS 61A CONCEPTS IN DATA ENGINEERING:")
    print("="*60)
    print("""
    1. ✅ Data Abstraction - DataRecord (selectors/constructors)
    2. ✅ Recursion - flatten_nested_data (tree recursion)
    3. ✅ Higher-Order Functions - DataStream (map/filter/reduce)
    4. ✅ Lazy Evaluation - Generators/Streams
    5. ✅ Composition - Pipeline composition
    6. ✅ Memoization - Caching for performance
    7. ✅ ETL Pipeline - Everything together!
    
    This project shows how fundamental concepts from CS 61A
    are the foundation of modern data engineering! 🎓
    """) 