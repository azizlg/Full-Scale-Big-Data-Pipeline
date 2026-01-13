import React, { useEffect, useState } from 'react';
import {
    AreaChart,
    Area,
    XAxis,
    YAxis,
    CartesianGrid,
    Tooltip,
    ResponsiveContainer
} from 'recharts';
import styles from './HistoryChart.module.css';
import { fetchTruckHistory } from '../services/influx';

const HistoryChart = ({ truckId, metric = 'rpm', color = '#38bdf8', title }) => {
    const [data, setData] = useState([]);

    useEffect(() => {
        if (!truckId) return;

        const loadData = async () => {
            const history = await fetchTruckHistory(truckId);
            setData(history);
        };

        loadData();
        const interval = setInterval(loadData, 5000);
        return () => clearInterval(interval);
    }, [truckId]);

    return (
        <div className={styles.chartContainer}>
            <div className={styles.header}>
                <h3>{title}</h3>
            </div>
            <div className={styles.chartWrapper}>
                <ResponsiveContainer width="100%" height="100%">
                    <AreaChart data={data} margin={{ top: 10, right: 10, left: 0, bottom: 0 }}>
                        <defs>
                            <linearGradient id={`gradient-${metric}`} x1="0" y1="0" x2="0" y2="1">
                                <stop offset="0%" stopColor={color} stopOpacity={0.4} />
                                <stop offset="100%" stopColor={color} stopOpacity={0.05} />
                            </linearGradient>
                        </defs>
                        <CartesianGrid
                            strokeDasharray="3 3"
                            stroke="rgba(71, 85, 105, 0.3)"
                            vertical={false}
                        />
                        <XAxis
                            dataKey="time"
                            stroke="#94a3b8"
                            tick={{ fontSize: 11, fill: '#94a3b8' }}
                            tickLine={false}
                            axisLine={{ stroke: 'rgba(71, 85, 105, 0.5)' }}
                        />
                        <YAxis
                            stroke="#94a3b8"
                            tick={{ fontSize: 11, fill: '#94a3b8' }}
                            tickLine={false}
                            axisLine={{ stroke: 'rgba(71, 85, 105, 0.5)' }}
                            width={50}
                        />
                        <Tooltip
                            contentStyle={{
                                backgroundColor: 'rgba(15, 23, 42, 0.95)',
                                border: '1px solid rgba(56, 189, 248, 0.3)',
                                borderRadius: '8px',
                                color: '#f1f5f9',
                                fontSize: '0.875rem',
                                padding: '0.75rem'
                            }}
                            labelStyle={{ color: '#94a3b8', marginBottom: '0.25rem' }}
                            itemStyle={{ color: color }}
                        />
                        <Area
                            type="monotone"
                            dataKey={metric}
                            stroke={color}
                            strokeWidth={2.5}
                            fillOpacity={1}
                            fill={`url(#gradient-${metric})`}
                            dot={false}
                            animationDuration={500}
                        />
                    </AreaChart>
                </ResponsiveContainer>
            </div>
        </div>
    );
};

export default HistoryChart;
