"""
Customer Segmentation Pipeline - RFM Analysis
Segments customers based on Recency, Frequency, Monetary value

CS 61A Concepts:
- Higher-order functions (map/filter/reduce)
- Data abstraction
- Function composition
"""

import json
from typing import Dict, List, Any, Tuple
from datetime import datetime, timedelta
import sys
import os

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from pipeline_engine import DataStream
from models import Order, User
from parsers import enrich_order_with_user
from processors import OrderProcessor


class CustomerSegmentationPipeline:
    """
    Customer segmentation using RFM (Recency, Frequency, Monetary) analysis.
    
    Segments:
    - Champions: Best customers (high R, F, M)
    - Loyal: Regular buyers (high F, M)
    - Potential: New promising customers (high R, low F)
    - At Risk: Losing them (low R, high F, M)
    - Hibernating: Need reactivation (low R, F, M)
    - Lost: Churned customers (very low R)
    """
    
    def __init__(self, orders_file: str, users_file: str):
        """
        Initialize pipeline.
        
        Args:
            orders_file: Path to orders JSONL
            users_file: Path to users JSONL
        """
        self.orders_file = orders_file
        self.users_file = users_file
        self.report = {}
        self.reference_date = datetime.now()  # Reference point for recency
    
    def load_jsonl(self, file_path: str) -> List[Dict[str, Any]]:
        """Load JSONL file"""
        data = []
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    if line.strip():
                        data.append(json.loads(line))
        except FileNotFoundError:
            print(f"Warning: {file_path} not found")
        return data
    
    def load_data(self) -> Tuple[List[Dict], List[Dict]]:
        """Load orders and users"""
        orders = self.load_jsonl(self.orders_file)
        users = self.load_jsonl(self.users_file)
        return orders, users
    
    def calculate_rfm_metrics(self, orders: List[Dict]) -> Dict[str, Dict[str, float]]:
     """
     Calculate RFM metrics for each customer.
     
     CS 61A: Map/Reduce pattern
     
     Returns:
         Dictionary mapping user_id to RFM metrics
     """
     from processors import OrderProcessor
     
     # Group orders by user
     processor = OrderProcessor(orders)
     grouped = processor.group_by_user()
     
     rfm_metrics = {}
     
     for user_id, user_orders in grouped.items():
         # Filter only completed orders
         completed_orders = [o for o in user_orders if o.get('status') == 'completed']
         
         if not completed_orders:
             continue
         
         # Frequency: count of orders
         frequency = len(completed_orders)
         
         # Monetary: sum of totals
         monetary = sum(order.get('total', 0.0) for order in completed_orders)
         
         # Recency: days since most recent order
         most_recent_order = max(
             completed_orders,
             key=lambda o: datetime.fromisoformat(o.get('timestamp', '1970-01-01T00:00:00'))
         )
         most_recent_date = datetime.fromisoformat(most_recent_order['timestamp'])
         recency = (self.reference_date - most_recent_date).days
         
         rfm_metrics[user_id] = {
             'recency': recency,
             'frequency': frequency,
             'monetary': monetary
         }
     
     return rfm_metrics
        

        
    
    def score_rfm(self, rfm_metrics: Dict[str, Dict]) -> Dict[str, Dict]:
     """
     Score RFM metrics on scale 1-5.
     
     CS 61A: Map transformation
     """
     if not rfm_metrics:
         return {}
     
     # Extract all R, F, M values
     recencies = [metrics['recency'] for metrics in rfm_metrics.values()]
     frequencies = [metrics['frequency'] for metrics in rfm_metrics.values()]
     monetaries = [metrics['monetary'] for metrics in rfm_metrics.values()]
     
     # Sort for percentile calculation
     recencies_sorted = sorted(recencies)
     frequencies_sorted = sorted(frequencies)
     monetaries_sorted = sorted(monetaries)
     
     # Helper function to get quintile thresholds
     def get_quintiles(values_sorted):
         """Get 20th, 40th, 60th, 80th percentiles"""
         n = len(values_sorted)
         if n == 0:
             return [0, 0, 0, 0]
         return [
             values_sorted[max(0, int(n * 0.2) - 1)],
             values_sorted[max(0, int(n * 0.4) - 1)],
             values_sorted[max(0, int(n * 0.6) - 1)],
             values_sorted[max(0, int(n * 0.8) - 1)]
         ]
     
     # Calculate quintiles
     r_quintiles = get_quintiles(recencies_sorted)
     f_quintiles = get_quintiles(frequencies_sorted)
     m_quintiles = get_quintiles(monetaries_sorted)
     
     # Helper function to score based on quintiles
     def score_value(value, quintiles, reverse=False):
         """
         Score value 1-5 based on quintiles.
         
         Args:
             value: Value to score
             quintiles: List of 4 quintile thresholds
             reverse: If True, lower values get higher scores (for Recency)
         """
         if reverse:
             # For Recency: lower is better
             if value <= quintiles[0]:
                 return 5
             elif value <= quintiles[1]:
                 return 4
             elif value <= quintiles[2]:
                 return 3
             elif value <= quintiles[3]:
                 return 2
             else:
                 return 1
         else:
             # For Frequency and Monetary: higher is better
             if value >= quintiles[3]:
                 return 5
             elif value >= quintiles[2]:
                 return 4
             elif value >= quintiles[1]:
                 return 3
             elif value >= quintiles[0]:
                 return 2
             else:
                 return 1
     
     # Score each customer
     scored_rfm = {}
     for user_id, metrics in rfm_metrics.items():
         r = metrics['recency']
         f = metrics['frequency']
         m = metrics['monetary']
         
         scored_rfm[user_id] = {
             'recency': r,
             'frequency': f,
             'monetary': m,
             'R_score': score_value(r, r_quintiles, reverse=True),  # Lower is better
             'F_score': score_value(f, f_quintiles, reverse=False),  # Higher is better
             'M_score': score_value(m, m_quintiles, reverse=False)   # Higher is better
         }
     
     return scored_rfm
         
     
    def segment_customers(self, scored_rfm: Dict[str, Dict]) -> Dict[str, str]:
        """
        Assign segment to each customer based on RFM scores.

        CS 61A: Pattern matching / conditional logic

        Args:
            scored_rfm: Dictionary with R_score, F_score, M_score

        Returns:
            Dictionary mapping user_id to segment name

        Segmentation rules:
        - Champions: R >= 4, F >= 4, M >= 4
        - Loyal: F >= 4, M >= 4
        - Potential: R >= 4, F <= 2
        - At Risk: R <= 2, F >= 3, M >= 3
        - Hibernating: R <= 2, F <= 2
        - Lost: R == 1
        """
        segments = {}

        for user_id, scores in scored_rfm.items():
            r = scores['R_score']
            f = scores['F_score']
            m = scores['M_score']

            # Segmentation logic (order matters!)
            if r >= 4 and f >= 4 and m >= 4:
                segment = 'Champions'
            elif f >= 4 and m >= 4:
                segment = 'Loyal'
            elif r >= 4 and f <= 2:
                segment = 'Potential'
            elif r <= 2 and f >= 3 and m >= 3:
                segment = 'At Risk'
            elif r == 1:
                segment = 'Lost'
            elif r <= 2 and f <= 2:
                segment = 'Hibernating'
            else:
                segment = 'Other'

            segments[user_id] = segment

        return segments
    
    def calculate_segment_stats(self, segments: Dict[str, str], 
                                scored_rfm: Dict[str, Dict],
                                orders: List[Dict]) -> Dict[str, Dict]:
        """
        Calculate statistics for each segment.
        
        Args:
            segments: user_id -> segment mapping
            scored_rfm: RFM scores for each user
            orders: List of orders
            
        Returns:
            Dictionary with stats per segment
        """
        # Group users by segment
        segment_users = {}
        for user_id, segment in segments.items():
            if segment not in segment_users:
                segment_users[segment] = []
            segment_users[segment].append(user_id)
        
        # Calculate stats for each segment
        stats = {}
        total_customers = len(segments)
        
        for segment, user_ids in segment_users.items():
            # Get monetary values for these users
            monetary_values = [
                scored_rfm[uid]['monetary'] 
                for uid in user_ids 
                if uid in scored_rfm
            ]
            
            total_revenue = sum(monetary_values)
            avg_monetary = total_revenue / len(monetary_values) if monetary_values else 0
            
            stats[segment] = {
                'count': len(user_ids),
                'percentage': (len(user_ids) / total_customers * 100) if total_customers > 0 else 0,
                'total_revenue': total_revenue,
                'avg_monetary': avg_monetary
            }
        
        return stats
    
    def generate_recommendations(self, segments: Dict[str, str]) -> Dict[str, List[str]]:
        """
        Generate marketing recommendations for each segment.
        
        Returns:
            Dictionary mapping segment to list of recommendations
        """
        recommendations = {
            'Champions': [
                'Send exclusive offers and early access to new products',
                'Request reviews and referrals',
                'Offer loyalty rewards and VIP treatment'
            ],
            'Loyal': [
                'Upsell higher value products',
                'Ask for reviews',
                'Engage on social media'
            ],
            'Potential': [
                'Offer onboarding support',
                'Recommend related products',
                'Build brand preference'
            ],
            'At Risk': [
                'Send win-back campaigns',
                'Offer limited-time discounts',
                'Gather feedback on what went wrong'
            ],
            'Hibernating': [
                'Reactivation emails with special offers',
                'Survey to understand why they left',
                'Show new products/features'
            ],
            'Lost': [
                'Ignore or aggressive win-back with deep discounts',
                'Remove from regular email list',
                'Final feedback survey'
            ]
        }
        
        # Count customers per segment
        segment_counts = {}
        for user_id, segment in segments.items():
            segment_counts[segment] = segment_counts.get(segment, 0) + 1
        
        # Return recommendations for segments that have customers
        return {
            segment: {
                'count': segment_counts.get(segment, 0),
                'recommendations': recs
            }
            for segment, recs in recommendations.items()
            if segment_counts.get(segment, 0) > 0
        }
    
    def run(self) -> Dict[str, Any]:
        """Run the customer segmentation pipeline"""
        print("="*60)
        print("RUNNING CUSTOMER SEGMENTATION PIPELINE")
        print("="*60)
        
        # Step 1: Load data
        print("\n1. Loading data...")
        orders, users = self.load_data()
        print(f"   Loaded {len(orders)} orders, {len(users)} users")
        
        # Step 2: Calculate RFM metrics
        print("\n2. Calculating RFM metrics...")
        rfm_metrics = self.calculate_rfm_metrics(orders)
        print(f"   Calculated metrics for {len(rfm_metrics)} customers")
        
        # Step 3: Score RFM
        print("\n3. Scoring RFM metrics...")
        scored_rfm = self.score_rfm(rfm_metrics)
        print(f"   Scored {len(scored_rfm)} customers")
        
        # Step 4: Segment customers
        print("\n4. Segmenting customers...")
        segments = self.segment_customers(scored_rfm)
        segment_distribution = {}
        for segment in segments.values():
            segment_distribution[segment] = segment_distribution.get(segment, 0) + 1
        print(f"   Segments: {segment_distribution}")
        
        # Step 5: Calculate stats
        print("\n5. Calculating segment statistics...")
        segment_stats = self.calculate_segment_stats(segments, scored_rfm, orders)
        
        # Step 6: Generate recommendations
        print("\n6. Generating recommendations...")
        recommendations = self.generate_recommendations(segments)
        
        # Build report
        self.report = {
            'rfm_metrics': rfm_metrics,
            'scored_rfm': scored_rfm,
            'segments': segments,
            'segment_stats': segment_stats,
            'recommendations': recommendations,
            'generated_at': datetime.now().isoformat(),
            'reference_date': self.reference_date.isoformat()
        }
        
        print("\n" + "="*60)
        print("PIPELINE COMPLETED!")
        print("="*60)
        
        return self.report
    
    def save_report(self, output_file: str):
        """Save report to JSON"""
        with open(output_file, 'w') as f:
            json.dump(self.report, f, indent=2)
        print(f"\nReport saved to: {output_file}")


def main():
    """Run customer segmentation pipeline"""
    import os
    
    # Get project root
    current_file = os.path.abspath(__file__)
    pipelines_dir = os.path.dirname(current_file)
    src_dir = os.path.dirname(pipelines_dir)
    project_root = os.path.dirname(src_dir)
    
    print(f"📂 Project root: {project_root}")
    
    # Initialize pipeline
    pipeline = CustomerSegmentationPipeline(
        orders_file=os.path.join(project_root, 'data', 'orders.jsonl'),
        users_file=os.path.join(project_root, 'data', 'users.jsonl')
    )
    
    # Run pipeline
    report = pipeline.run()
    
    # Save report
    output_file = os.path.join(project_root, 'output', 'customer_segments.json')
    pipeline.save_report(output_file)
    
    # Print summary
    print("\n" + "="*60)
    print("CUSTOMER SEGMENTATION SUMMARY")
    print("="*60)
    
    segments = report.get('segment_stats', {})
    total_customers = sum(s.get('count', 0) for s in segments.values())
    
    print(f"\nTotal Customers Analyzed: {total_customers}")
    print("\nSegment Distribution:")
    for segment, stats in sorted(segments.items(), key=lambda x: x[1].get('total_revenue', 0), reverse=True):
        count = stats.get('count', 0)
        revenue = stats.get('total_revenue', 0)
        avg = stats.get('avg_monetary', 0)
        pct = stats.get('percentage', 0)
        print(f"\n  {segment}:")
        print(f"    Customers: {count} ({pct:.1f}%)")
        print(f"    Total Revenue: ${revenue:.2f}")
        print(f"    Avg per Customer: ${avg:.2f}")
    
    print("\n" + "="*60)
    print("TOP RECOMMENDATIONS BY SEGMENT")
    print("="*60)
    
    recommendations = report.get('recommendations', {})
    for segment, data in recommendations.items():
        if data['count'] > 0:
            print(f"\n{segment} ({data['count']} customers):")
            for i, rec in enumerate(data['recommendations'][:2], 1):
                print(f"  {i}. {rec}")


if __name__ == "__main__":
    main()