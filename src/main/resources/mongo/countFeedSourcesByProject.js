db.FeedSource.aggregate([
    {
        $group: {
            _id: "$projectId",
            feedSourceCount: { $sum: 1 } // or { $count: {} }
        }
    }
])
