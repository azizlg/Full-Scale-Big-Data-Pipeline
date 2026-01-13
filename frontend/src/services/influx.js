export const fetchLatestTruckData = async () => {
    const query = `
    SELECT 
      last("rpm") as "rpm", 
      last("temperature") as "temperature", 
      last("vibration") as "vibration",
      last("oil_pressure") as "oil_pressure",
      last("fuel_level") as "fuel_level",
      last("failure_probability") as "failure_probability",
      last("failure_prediction") as "failure_prediction"
    FROM "truck_telemetry" 
    WHERE time > now() - 5m 
    GROUP BY "truck_id"
  `;

    try {
        const response = await fetch(`/api/influx/query?db=truck_telemetry&q=${encodeURIComponent(query)}`);
        const data = await response.json();
        console.log('InfluxDB Latest Data Response:', data);
        return parseInfluxResponse(data);
    } catch (error) {
        console.error("Error fetching truck data:", error);
        return [];
    }
};

export const fetchTruckHistory = async (truckId, duration = '15m') => {
    const query = `
    SELECT "rpm", "temperature", "vibration", "failure_probability"
    FROM "truck_telemetry" 
    WHERE "truck_id" = '${truckId}' AND time > now() - ${duration}
  `;

    try {
        const response = await fetch(`/api/influx/query?db=truck_telemetry&q=${encodeURIComponent(query)}`);
        const data = await response.json();
        console.log('InfluxDB History Response for', truckId, ':', data);
        return parseInfluxHistoryResponse(data);
    } catch (error) {
        console.error("Error fetching history:", error);
        return [];
    }
};

const parseInfluxResponse = (data) => {
    if (!data?.results?.[0]?.series) {
        console.warn('No series data in response');
        return [];
    }

    return data.results[0].series.map(series => {
        const columns = series.columns;
        const values = series.values[0];
        const truckId = series.tags.truck_id;

        const obj = { truckId };
        columns.forEach((col, index) => {
            if (col !== 'time') {
                obj[col] = values[index];
            }
        });

        // Calculate risk_score from failure_probability for compatibility
        if (obj.failure_probability !== null && obj.failure_probability !== undefined) {
            obj.risk_score = obj.failure_probability / 100; // Convert to 0-1 range
        } else {
            obj.risk_score = 0;
        }

        // Determine status based on risk score
        if (obj.risk_score > 0.7) {
            obj.status = 'danger';
        } else if (obj.risk_score > 0.4) {
            obj.status = 'warning';
        } else {
            obj.status = 'normal';
        }

        return obj;
    });
};

const parseInfluxHistoryResponse = (data) => {
    if (!data?.results?.[0]?.series || !data.results[0].series[0]) {
        console.warn('No history series data in response');
        return [];
    }

    const series = data.results[0].series[0];
    if (!series.values) return [];

    const columns = series.columns;

    return series.values.map(row => {
        const point = {};
        columns.forEach((col, index) => {
            point[col] = row[index];
        });
        // Convert time to readable format
        point.time = new Date(point.time).toLocaleTimeString();
        return point;
    });
};
