"""
Fair Value Model
Calculates the theoretical price of a 'Yes' share based on Spot Price, 
Strike Price, Volatility, and Time Remaining.
"""
import math
from dataclasses import dataclass

@dataclass
class FairValueResult:
    fair_price: float
    confidence: float # 0.0 to 1.0 (How sure are we?)
    drift: float      # Distance from strike

class FairValueModel:
    def __init__(self, volatility_per_min: float = 0.0007):
        # v19e: 0.07%/min default (was 0.15%). Realized median = 0.079%/min.
        # Lower vol = more extreme FV predictions = better calibration (21% Brier improvement).
        self.vol_per_min = volatility_per_min

    def update_volatility(self, new_vol: float):
        """Update volatility dynamically based on market conditions."""
        # v23: Raised floor from 0.02% to 0.06%. Market-implied vol averages 0.09%/min,
        # but EWMA decays to ~0.04% during calm periods. Old 0.02% floor let FV slam to
        # extremes, creating 9c systematic bias vs market. 0.06% floor + 1.5x EWMA
        # multiplier (applied at call site) reduces divergence by 37%.
        self.vol_per_min = max(0.0006, min(0.002, new_vol))

    def calculate_fair_value(
        self,
        spot_price: float,
        strike_price: float,
        minutes_remaining: float,
        is_above_strike: bool = True # Is this an "Up" or "Down" market?
    ) -> float:
        """
        Calculate fair value probability (0.0 to 1.0) using Z-Score.
        
        Logic: 
        How many standard deviations away is the strike?
        """
        if minutes_remaining <= 0:
            # Expired: If Spot > Strike, price is 1.0, else 0.0
            if spot_price > strike_price:
                return 1.0 if is_above_strike else 0.0
            else:
                return 0.0 if is_above_strike else 1.0

        # 1. Calculate Expected Volatility over remaining time
        # Vol scales with sqrt(time)
        vol_over_time = self.vol_per_min * math.sqrt(minutes_remaining)
        
        # 2. Calculate Z-Score (Number of Std Devs away)
        # diff percent = (Spot - Strike) / Spot
        diff_pct = (spot_price - strike_price) / spot_price
        
        # z = diff / vol
        z_score = diff_pct / vol_over_time
        
        # 3. Convert Z-Score to Probability (CDF - Cumulative Distribution Function)
        # Using error function approximation for Normal CDF
        probability = 0.5 * (1 + math.erf(z_score / math.sqrt(2)))
        
        # If market is "Down" (Below Strike), invert probability
        if not is_above_strike:
            probability = 1.0 - probability
            
        return max(0.01, min(0.99, probability))

# Usage Example:
if __name__ == "__main__":
    # Test Case: BTC is $91,200. Strike is $91,000. 10 mins left.
    # We are $200 ITM (In The Money).
    model = FairValueModel()
    
    spot = 91200
    strike = 91000
    mins = 10
    
    fv = model.calculate_fair_value(spot, strike, mins, is_above_strike=True)
    print(f"Spot: ${spot}, Strike: ${strike}, Time: {mins}m")
    print(f"Fair Value (YES): {fv:.4f}") # Should be > 0.50
