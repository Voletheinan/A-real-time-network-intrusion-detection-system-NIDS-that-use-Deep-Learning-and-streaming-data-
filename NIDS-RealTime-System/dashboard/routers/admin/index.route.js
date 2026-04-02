const dashboardRoute = require('./dashboard.route');
const incidentsRoute = require('./incidents.route');
const protectedAssetsRoute = require('./protected-assets.route');


module.exports = (app) => {
    const PATH_ADMIN = app.locals.prefixAdmin; 
    app.use(PATH_ADMIN + '/dashboard', dashboardRoute);
    app.use(PATH_ADMIN + '/incidents', incidentsRoute);
    app.use(PATH_ADMIN + '/protected-assets', protectedAssetsRoute);
};
