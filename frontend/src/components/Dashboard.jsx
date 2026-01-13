import React, { useEffect, useState, useRef } from 'react';
import { Activity, Thermometer, Zap, AlertTriangle, TrendingUp, Gauge } from 'lucide-react';
import MetricCard from './MetricCard';
import TruckList from './TruckList';
import HistoryChart from './HistoryChart';
import { fetchLatestTruckData } from '../services/influx';
import styles from './Dashboard.module.css';

const Dashboard = () => {
    const [trucks, setTrucks] = useState([]);
    const [selectedTruckId, setSelectedTruckId] = useState(null);
    const [loading, setLoading] = useState(true);
    const hasSetInitialSelection = useRef(false);

    useEffect(() => {
        const fetchData = async () => {
            const data = await fetchLatestTruckData();
            const sortedData = data.sort((a, b) => (b.risk_score || 0) - (a.risk_score || 0));
            setTrucks(sortedData);

            // Only set initial selection once, when component first loads
            if (!hasSetInitialSelection.current && sortedData.length > 0) {
                setSelectedTruckId(sortedData[0].truckId);
                hasSetInitialSelection.current = true;
            }
            setLoading(false);
        };

        fetchData();
        const interval = setInterval(fetchData, 2000);
        return () => clearInterval(interval);
    }, []);

    const selectedTruck = trucks.find(t => t.truckId === selectedTruckId) || trucks[0];

    const totalTrucks = trucks.length;
    const activeTrucks = trucks.filter(t => t.status !== 'offline').length;
    const highRiskTrucks = trucks.filter(t => t.risk_score > 0.7).length;
    const avgTemp = trucks.length ? (trucks.reduce((acc, t) => acc + (t.temperature || 0), 0) / trucks.length).toFixed(1) : 0;
    const avgRisk = trucks.length ? (trucks.reduce((acc, t) => acc + (t.risk_score || 0), 0) / trucks.length * 100).toFixed(1) : 0;

    if (loading && trucks.length === 0) {
        return <div className={styles.loading}>Loading Telemetry Data...</div>;
    }

    return (
        <div className={styles.dashboard}>
            <header className={styles.header}>
                <div className={styles.headerContent}>
                    <div className={styles.headerTitle}>
                        <h1>Fleet Monitoring Dashboard</h1>
                        <p>Real-time Telemetry & Predictive Maintenance System</p>
                    </div>
                    <div className={styles.systemStatus}>
                        <span className={styles.statusDot}></span>
                        <span>System Operational</span>
                    </div>
                </div>
            </header>

            <div className={styles.metricsRow}>
                <MetricCard
                    title="Fleet Size"
                    value={totalTrucks}
                    unit="vehicles"
                    icon={Activity}
                    status="neutral"
                />
                <MetricCard
                    title="Active Status"
                    value={activeTrucks}
                    unit={`of ${totalTrucks}`}
                    icon={Zap}
                    status="success"
                />
                <MetricCard
                    title="Avg Temperature"
                    value={avgTemp}
                    unit="°C"
                    icon={Thermometer}
                    status={avgTemp > 95 ? 'danger' : avgTemp > 85 ? 'warning' : 'neutral'}
                />
                <MetricCard
                    title="High Risk"
                    value={highRiskTrucks}
                    unit="units"
                    icon={AlertTriangle}
                    status={highRiskTrucks > 0 ? 'danger' : 'success'}
                />
                <MetricCard
                    title="Avg Risk Score"
                    value={avgRisk}
                    unit="%"
                    icon={Gauge}
                    status={avgRisk > 70 ? 'danger' : avgRisk > 40 ? 'warning' : 'success'}
                />
                <MetricCard
                    title="System Health"
                    value={((1 - (highRiskTrucks / (totalTrucks || 1))) * 100).toFixed(0)}
                    unit="%"
                    icon={TrendingUp}
                    status="success"
                />
            </div>

            <div className={styles.mainLayout}>
                <aside className={styles.sidebar}>
                    <div className={styles.sidebarHeader}>
                        <h2>Fleet Units</h2>
                        <span className={styles.badge}>{totalTrucks}</span>
                    </div>
                    <div className={styles.truckListWrapper}>
                        <TruckList
                            trucks={trucks}
                            selectedId={selectedTruckId}
                            onSelect={setSelectedTruckId}
                        />
                    </div>
                </aside>

                <main className={styles.mainContent}>
                    {selectedTruck ? (
                        <>
                            <div className={styles.contentHeader}>
                                <div className={styles.truckInfo}>
                                    <h2>{selectedTruck.truckId}</h2>
                                    <div className={styles.truckMeta}>
                                        <span className={styles.metaBadge}>
                                            Risk: {(selectedTruck.risk_score * 100).toFixed(1)}%
                                        </span>
                                        <span className={styles.metaBadge}>
                                            Status: {selectedTruck.status || 'Active'}
                                        </span>
                                    </div>
                                </div>
                            </div>

                            <div className={styles.chartsContainer}>
                                <div className={styles.chartRow}>
                                    <div className={styles.chartWrapper}>
                                        <HistoryChart
                                            truckId={selectedTruckId}
                                            metric="rpm"
                                            title="Engine RPM"
                                            color="#3b82f6"
                                        />
                                    </div>
                                    <div className={styles.chartWrapper}>
                                        <HistoryChart
                                            truckId={selectedTruckId}
                                            metric="temperature"
                                            title="Engine Temperature (°C)"
                                            color="#ef4444"
                                        />
                                    </div>
                                </div>

                                <div className={styles.chartRow}>
                                    <div className={styles.chartWrapper}>
                                        <HistoryChart
                                            truckId={selectedTruckId}
                                            metric="vibration"
                                            title="Vibration Levels"
                                            color="#f59e0b"
                                        />
                                    </div>
                                    <div className={styles.chartWrapper}>
                                        <HistoryChart
                                            truckId={selectedTruckId}
                                            metric="failure_probability"
                                            title="ML Risk Prediction (%)"
                                            color="#8b5cf6"
                                        />
                                    </div>
                                </div>
                            </div>
                        </>
                    ) : (
                        <div className={styles.noSelection}>
                            <AlertTriangle size={48} />
                            <p>Select a truck from the list to view telemetry data</p>
                        </div>
                    )}
                </main>
            </div>
        </div>
    );
};

export default Dashboard;
