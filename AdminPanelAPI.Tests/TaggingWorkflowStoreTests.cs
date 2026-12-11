using AdminPanelAPI.Services;

namespace AdminPanelAPI.Tests;

public class TaggingWorkflowStoreTests
{
    [Theory]
    [InlineData(0, "Standard", 0.55)]
    [InlineData(499, "Standard", 0.55)]
    [InlineData(500, "Bonus Tier 1", 0.65)]
    [InlineData(999, "Bonus Tier 1", 0.65)]
    [InlineData(1000, "Bonus Tier 2", 0.75)]
    [InlineData(2500, "Bonus Tier 2", 0.75)]
    public void Pay_tier_picks_highest_matching_threshold(int shots, string expectedTier, double expectedRate)
    {
        var rate = TaggingWorkflowStore.PickPayRate(shots, TaggingWorkflowStore.DefaultPayRates);
        Assert.Equal(expectedTier, rate.Tier);
        Assert.Equal((decimal)expectedRate, rate.RatePerShot);
    }

    [Fact]
    public void Billing_window_uses_calendar_month_and_due_day_before_end()
    {
        var (start, end, due, pay) = TaggingWorkflowStore.BillingWindow(new DateOnly(2026, 10, 15), 0);
        Assert.Equal(new DateOnly(2026, 10, 1), start);
        Assert.Equal(new DateOnly(2026, 10, 31), end);
        Assert.Equal(new DateOnly(2026, 10, 30), due);
        Assert.Equal(new DateOnly(2026, 10, 31), pay);

        var prev = TaggingWorkflowStore.BillingWindow(new DateOnly(2026, 10, 15), -1);
        Assert.Equal(new DateOnly(2026, 9, 1), prev.Start);
        Assert.Equal(new DateOnly(2026, 9, 30), prev.End);
        Assert.Equal(new DateOnly(2026, 9, 29), prev.DueDate);
    }
}
